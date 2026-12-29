import { deliverClaimedOutboxRecord, DEFAULT_LEASE_SECONDS } from "./outbox";
import { PgMuseRepository } from "./pg-repository";
import type { DeadLetterNotifier, MuseAwsConfig, MuseRepository, SecretProvider, WriteMode } from "./ports";
import { createAwsSsmFetcher, createDsqlPgClient, createSqsDeadLetterNotifier } from "./runtime";
import type { DnsLookupFn } from "./ssrf";
import { SsmSecretProvider } from "./ssm-secrets";

export interface SqsRecord {
  messageId: string;
  body: string;
}

export interface SqsEvent {
  Records: SqsRecord[];
}

export interface SqsBatchResponse {
  batchItemFailures: { itemIdentifier: string }[];
}

export interface DeliveryLambdaDeps {
  repo: MuseRepository;
  secretProvider: SecretProvider;
  deadLetterNotifier: DeadLetterNotifier;
  staticConfig?: Partial<MuseAwsConfig>;
  fetchImpl?: typeof fetch;
  now?: () => Date;
  random?: () => number;
  dnsLookupFn?: DnsLookupFn;
}

export function createMuseDeliveryLambdaHandler(deps: DeliveryLambdaDeps) {
  const fetchImpl = deps.fetchImpl ?? fetch;
  const now = deps.now ?? (() => new Date());

  return async function handleSqsEvent(event: SqsEvent): Promise<SqsBatchResponse> {
    const failures: { itemIdentifier: string }[] = [];

    // R18/R19 freeze fix: DO NOT mutate outbox rows during WRITE_MODE=readonly
    if (deps.staticConfig?.WRITE_MODE === "readonly") {
      return {
        batchItemFailures: event.Records.map((r) => ({ itemIdentifier: r.messageId })),
      };
    }

    const secrets = await deps.secretProvider.getSecrets(now().getTime());
    const config: MuseAwsConfig = {
      PUBLIC_ORIGIN: "https://internal.invalid",
      ...deps.staticConfig,
      ...secrets,
    };

    const leaseOwner = `sqs_${crypto.randomUUID()}`;
    for (const rec of event.Records) {
      let outboxId: string | undefined;
      try {
        const parsed = JSON.parse(rec.body) as { outboxId?: string };
        outboxId = parsed.outboxId;
      } catch {
        // Malformed SQS payload -> fail to route to SQS DLQ
        failures.push({ itemIdentifier: rec.messageId });
        continue;
      }
      if (!outboxId) {
        failures.push({ itemIdentifier: rec.messageId });
        continue;
      }

      // M4: claimOutboxById enforces BOTH atomic lease AND next_attempt_at <= now!
      const claimed = await deps.repo.claimOutboxById(outboxId, now().toISOString(), leaseOwner, DEFAULT_LEASE_SECONDS);
      if (!claimed) {
        // Already delivered, leased by another worker, or not due yet -> ACK without duplicate send (sweeper handles future due)
        continue;
      }

      const outcome = await deliverClaimedOutboxRecord(claimed, deps.repo, config, leaseOwner, fetchImpl, now, {
        random: deps.random,
        dnsLookupFn: deps.dnsLookupFn,
        deadLetterNotifier: deps.deadLetterNotifier,
      });

      if (outcome === "retried") {
        // Transient failure -> report batchItemFailure so SQS redelivers after visibility timeout
        failures.push({ itemIdentifier: rec.messageId });
      }
      // Note: "dead" records were explicitly sent to deadLetterNotifier (DLQ) inside deliverClaimedOutboxRecord (M4)
    }

    return { batchItemFailures: failures };
  };
}

let cachedHandler: ((event: SqsEvent) => Promise<SqsBatchResponse>) | null = null;

function getRuntimeHandler() {
  if (cachedHandler) return cachedHandler;
  const region = process.env.AWS_REGION ?? "ap-northeast-1";
  const prefix = process.env.SSM_PREFIX ?? "/relay/muse-relay/stg";
  const dsqlEndpoint = process.env.DSQL_ENDPOINT;
  if (!dsqlEndpoint) throw new Error("DSQL_ENDPOINT env var is required");
  const dlqUrl = process.env.OUTBOX_DLQ_URL;
  if (!dlqUrl) throw new Error("OUTBOX_DLQ_URL env var is required");

  const db = createDsqlPgClient({
    endpoint: dsqlEndpoint,
    dbUser: process.env.DSQL_DB_USER ?? "relay_app",
    region,
    roleMode: "runtime",
    ssl: true,
  });

  // M7: Delivery role ONLY receives WEBHOOK_SIGNING_SECRET (never MUSE_API_TOKEN / GROK_API_TOKEN!)
  const secretProvider = new SsmSecretProvider({
    parameterMap: {
      WEBHOOK_SIGNING_SECRET: `${prefix}/WEBHOOK_SIGNING_SECRET`,
    },
    requiredKeys: [],
    fetcher: createAwsSsmFetcher(region),
  });

  cachedHandler = createMuseDeliveryLambdaHandler({
    repo: new PgMuseRepository(db),
    secretProvider,
    deadLetterNotifier: createSqsDeadLetterNotifier(region, dlqUrl),
    staticConfig: {
      WRITE_MODE: (process.env.WRITE_MODE as WriteMode | undefined) ?? "writable",
      WEBHOOK_ALLOWED_HOSTS: process.env.WEBHOOK_ALLOWED_HOSTS ?? "",
    },
  });
  return cachedHandler;
}

export async function handler(event: SqsEvent): Promise<SqsBatchResponse> {
  return getRuntimeHandler()(event);
}
