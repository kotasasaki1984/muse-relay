import { SendMessageCommand, SQSClient } from "@aws-sdk/client-sqs";
import { GetParametersCommand, SSMClient } from "@aws-sdk/client-ssm";
import { DsqlSigner } from "@aws-sdk/dsql-signer";
import { Pool } from "pg";
import { type DsqlConnectionConfig, type PgQueryable, type PgTransactionClient, validateDsqlConnectionConfig } from "./dsql-client";
import type { DeadLetterNotifier, OutboxNotifier, OutboxRecord } from "./ports";
import type { SsmParameterFetcher } from "./ssm-secrets";

/**
 * Creates a real Aurora DSQL PostgreSQL transaction client using pg.Pool + IAM DsqlSigner + mandatory TLS (M1/R14).
 */
export function createDsqlPgClient(cfg: DsqlConnectionConfig): PgTransactionClient & { close(): Promise<void> } {
  validateDsqlConnectionConfig(cfg);
  const signer = new DsqlSigner({
    hostname: cfg.endpoint,
    region: cfg.region,
  });

  const pool = new Pool({
    host: cfg.endpoint,
    port: 5432,
    database: "postgres",
    user: cfg.dbUser,
    password: async () =>
      cfg.roleMode === "migration" && cfg.dbUser === "admin"
        ? signer.getDbConnectAdminAuthToken()
        : signer.getDbConnectAuthToken(),
    ssl: { rejectUnauthorized: true },
    max: 4,
    connectionTimeoutMillis: 4000,
    idleTimeoutMillis: 30_000,
  });

  return {
    async query<T = Record<string, unknown>>(sql: string, params?: unknown[]) {
      const res = await pool.query(sql, params);
      return { rows: res.rows as T[], rowCount: res.rowCount };
    },
    async transaction<T>(fn: (tx: PgQueryable) => Promise<T>): Promise<T> {
      const client = await pool.connect();
      try {
        await client.query("BEGIN");
        const tx: PgQueryable = {
          async query<R = Record<string, unknown>>(sql: string, params?: unknown[]) {
            const res = await client.query(sql, params);
            return { rows: res.rows as R[], rowCount: res.rowCount };
          },
        };
        const out = await fn(tx);
        await client.query("COMMIT");
        return out;
      } catch (err) {
        try {
          await client.query("ROLLBACK");
        } catch {
          // ignore rollback error
        }
        throw err;
      } finally {
        client.release();
      }
    },
    async close() {
      await pool.end();
    },
  };
}

/**
 * Real AWS SSM Parameter Store fetcher with WithDecryption: true and AbortSignal timeout (M1/M7/R15).
 */
export function createAwsSsmFetcher(region: string): SsmParameterFetcher {
  const client = new SSMClient({ region });
  return {
    async getParameters(names: string[], signal?: AbortSignal): Promise<Record<string, string>> {
      const out: Record<string, string> = {};
      // SSM GetParameters supports up to 10 names per call
      for (let i = 0; i < names.length; i += 10) {
        const chunk = names.slice(i, i + 10);
        const res = await client.send(
          new GetParametersCommand({ Names: chunk, WithDecryption: true }),
          signal ? { abortSignal: signal } : undefined,
        );
        for (const p of res.Parameters ?? []) {
          if (p.Name && p.Value !== undefined) out[p.Name] = p.Value;
        }
      }
      return out;
    },
  };
}

/** Real AWS SQS outbox fast-path notifier (M1). */
export function createSqsOutboxNotifier(region: string, queueUrl: string): OutboxNotifier {
  const sqs = new SQSClient({ region });
  return {
    async enqueue(outboxId: string): Promise<void> {
      await sqs.send(
        new SendMessageCommand({
          QueueUrl: queueUrl,
          MessageBody: JSON.stringify({ outboxId }),
        }),
      );
    },
  };
}

/** Real AWS SQS DLQ notifier for permanently dead outbox records (M4/D4). */
export function createSqsDeadLetterNotifier(region: string, dlqUrl: string): DeadLetterNotifier {
  const sqs = new SQSClient({ region });
  return {
    async sendDead(record: OutboxRecord, reason: string): Promise<void> {
      await sqs.send(
        new SendMessageCommand({
          QueueUrl: dlqUrl,
          MessageBody: JSON.stringify({
            outboxId: record.id,
            eventId: record.event_id,
            attempts: record.attempts,
            reason,
          }),
        }),
      );
    },
  };
}
