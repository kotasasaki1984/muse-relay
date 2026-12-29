import { processOutboxBatch } from "../../core/outbox";
import type { MuseConfig, MuseRepository, SecretProvider } from "../../core/ports";
import { cleanup } from "../../relay";

export interface CleanupLambdaDeps {
  repo: MuseRepository;
  secretProvider: SecretProvider;
  staticConfig?: Partial<MuseConfig>;
  fetchImpl?: typeof fetch;
  now?: () => Date;
  batchSize?: number;
}

/**
 * EventBridge Scheduler target (disabled by default in CDK, R16):
 * 1. Sweeps pending outbox records (recovers any DB-committed rows whose SQS enqueue failed, R6).
 * 2. Runs bounded batch cleanup (<= 500 rows/tx, below DSQL 3000 row limit, R13).
 */
export function createCleanupLambdaHandler(deps: CleanupLambdaDeps) {
  const fetchImpl = deps.fetchImpl ?? ((...args: Parameters<typeof fetch>) => fetch(...args));
  const now = deps.now ?? (() => new Date());

  return async function handler() {
    const secrets = await deps.secretProvider.load();
    const config: MuseConfig = {
      ...deps.staticConfig,
      GROK_RELAY_KEY: secrets.GROK_RELAY_KEY ?? "",
      MUSE_CONNECTOR_KEY: secrets.MUSE_CONNECTOR_KEY ?? "",
      GROK_WEBHOOK_URL: secrets.GROK_WEBHOOK_URL ?? deps.staticConfig?.GROK_WEBHOOK_URL,
      GROK_WEBHOOK_SECRET: secrets.GROK_WEBHOOK_SECRET,
      GROK_WEBHOOK_AUTH_HEADER: secrets.GROK_WEBHOOK_AUTH_HEADER,
    };
    const outbox = await processOutboxBatch(deps.repo, config, fetchImpl, now, { limit: 50 });
    await cleanup(deps.repo, now(), deps.batchSize ?? 500);
    return { ok: true, outbox };
  };
}
