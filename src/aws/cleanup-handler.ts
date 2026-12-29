import { type OutboxProcessSummary, processOutboxBatch } from "./outbox";
import { PgMuseRepository } from "./pg-repository";
import type { CleanupResult, DeadLetterNotifier, MuseAwsConfig, MuseRepository, SecretProvider, WriteMode } from "./ports";
import { createAwsSsmFetcher, createDsqlPgClient, createSqsDeadLetterNotifier } from "./runtime";
import type { DnsLookupFn } from "./ssrf";
import { SsmSecretProvider } from "./ssm-secrets";

export interface CleanupLambdaDeps {
  repo: MuseRepository;
  secretProvider?: SecretProvider;
  deadLetterNotifier?: DeadLetterNotifier;
  staticConfig?: Partial<MuseAwsConfig>;
  fetchImpl?: typeof fetch;
  now?: () => Date;
  dnsLookupFn?: DnsLookupFn;
}

export interface CleanupLambdaResult {
  frozen: boolean;
  skipped: boolean;
  cleanup: CleanupResult | null;
  outbox: OutboxProcessSummary | null;
}

export function createMuseCleanupLambdaHandler(deps: CleanupLambdaDeps) {
  const now = deps.now ?? (() => new Date());
  const fetchImpl = deps.fetchImpl ?? fetch;

  return async function handleCleanupEvent(): Promise<CleanupLambdaResult> {
    // R18/R19 freeze fix: NEVER mutate DB (cleanup or outbox) while WRITE_MODE=readonly!
    if (deps.staticConfig?.WRITE_MODE === "readonly") {
      return { frozen: true, skipped: true, cleanup: null, outbox: null };
    }

    const nowDate = now();
    const nowMs = nowDate.getTime();
    const nowIso = nowDate.toISOString();

    const cleanup = await deps.repo.cleanupBounded(
      {
        messageCutoffIso: new Date(nowMs - 7 * 24 * 60 * 60 * 1000).toISOString(),
        rateLimitCutoffIso: new Date(nowMs - 24 * 60 * 60 * 1000).toISOString(),
        outboxCutoffIso: new Date(nowMs - 24 * 60 * 60 * 1000).toISOString(),
        nowIso,
      },
      500,
    );

    const secrets = deps.secretProvider ? await deps.secretProvider.getSecrets(nowMs) : {};
    const config: MuseAwsConfig = {
      PUBLIC_ORIGIN: "https://internal.invalid",
      ...deps.staticConfig,
      ...secrets,
    };

    // M4: Bounded 5-row sweeper (5 * 5s = 25s << 60s Lambda timeout)
    const outbox = await processOutboxBatch(deps.repo, config, fetchImpl, now, {
      limit: 5,
      dnsLookupFn: deps.dnsLookupFn,
      deadLetterNotifier: deps.deadLetterNotifier,
    });

    return { frozen: false, skipped: false, cleanup, outbox };
  };
}

let cachedHandler: (() => Promise<CleanupLambdaResult>) | null = null;

function getRuntimeHandler() {
  if (cachedHandler) return cachedHandler;
  const region = process.env.AWS_REGION ?? "ap-northeast-1";
  const prefix = process.env.SSM_PREFIX ?? "/relay/muse-relay/stg";
  const dsqlEndpoint = process.env.DSQL_ENDPOINT;
  if (!dsqlEndpoint) throw new Error("DSQL_ENDPOINT env var is required");
  const dlqUrl = process.env.OUTBOX_DLQ_URL;

  const db = createDsqlPgClient({
    endpoint: dsqlEndpoint,
    dbUser: process.env.DSQL_DB_USER ?? "relay_app",
    region,
    roleMode: "runtime",
    ssl: true,
  });

  // Optional webhook signing secret only when sweeper is enabled; cleanup role gets ZERO API tokens (M7)
  const secretProvider = process.env.SWEEP_WEBHOOK_SECRET === "true"
    ? new SsmSecretProvider({
        parameterMap: { WEBHOOK_SIGNING_SECRET: `${prefix}/WEBHOOK_SIGNING_SECRET` },
        requiredKeys: [],
        fetcher: createAwsSsmFetcher(region),
      })
    : undefined;

  cachedHandler = createMuseCleanupLambdaHandler({
    repo: new PgMuseRepository(db),
    secretProvider,
    deadLetterNotifier: dlqUrl ? createSqsDeadLetterNotifier(region, dlqUrl) : undefined,
    staticConfig: {
      WRITE_MODE: (process.env.WRITE_MODE as WriteMode | undefined) ?? "writable",
      WEBHOOK_ALLOWED_HOSTS: process.env.WEBHOOK_ALLOWED_HOSTS ?? "",
    },
  });
  return cachedHandler;
}

export async function handler(): Promise<CleanupLambdaResult> {
  return getRuntimeHandler()();
}
