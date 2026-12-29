import { deliverOutboxRecord } from "../../core/outbox";
import type { MuseConfig, MuseRepository, SecretProvider } from "../../core/ports";

export interface SqsEvent {
  Records: Array<{ messageId: string; body: string }>;
}

export interface SqsBatchResponse {
  batchItemFailures: Array<{ itemIdentifier: string }>;
}

export interface DeliveryLambdaDeps {
  repo: MuseRepository;
  secretProvider: SecretProvider;
  staticConfig?: Partial<MuseConfig>;
  fetchImpl?: typeof fetch;
  now?: () => Date;
  random?: () => number;
}

/**
 * SQS-triggered durable delivery Lambda with partial batch failure reporting (R6).
 * - Idempotent against SQS at-least-once redelivery (already-delivered rows are skipped).
 * - Transient failures return the messageId in batchItemFailures so SQS retries up to maxReceiveCount -> DLQ.
 */
export function createDeliveryLambdaHandler(deps: DeliveryLambdaDeps) {
  const fetchImpl = deps.fetchImpl ?? ((...args: Parameters<typeof fetch>) => fetch(...args));
  const now = deps.now ?? (() => new Date());

  return async function handler(event: SqsEvent): Promise<SqsBatchResponse> {
    const secrets = await deps.secretProvider.load();
    const config: MuseConfig = {
      ...deps.staticConfig,
      GROK_RELAY_KEY: secrets.GROK_RELAY_KEY ?? "",
      MUSE_CONNECTOR_KEY: secrets.MUSE_CONNECTOR_KEY ?? "",
      GROK_WEBHOOK_URL: secrets.GROK_WEBHOOK_URL ?? deps.staticConfig?.GROK_WEBHOOK_URL,
      GROK_WEBHOOK_SECRET: secrets.GROK_WEBHOOK_SECRET,
      GROK_WEBHOOK_AUTH_HEADER: secrets.GROK_WEBHOOK_AUTH_HEADER,
    };

    const batchItemFailures: Array<{ itemIdentifier: string }> = [];
    for (const msg of event.Records) {
      let outboxId: string;
      try {
        const parsed = JSON.parse(msg.body) as { outboxId?: string };
        if (typeof parsed.outboxId !== "string" || !parsed.outboxId) {
          continue; // malformed message: drop instead of poison-looping
        }
        outboxId = parsed.outboxId;
      } catch {
        continue;
      }

      const record = await deps.repo.getOutboxById(outboxId);
      if (!record || record.status !== "pending") {
        continue; // idempotent skip (already delivered or dead)
      }

      const outcome = await deliverOutboxRecord(deps.repo, config, record, fetchImpl, now, {
        random: deps.random,
      });
      if (outcome === "retried") {
        batchItemFailures.push({ itemIdentifier: msg.messageId });
      }
    }
    return { batchItemFailures };
  };
}
