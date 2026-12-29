import type {
  CleanupResult,
  ListMessagesInput,
  ListMessagesResult,
  MuseRepository,
  OutboxRecord,
  PostMessageInput,
  PostMessageResult,
  SignalSummary,
} from "../../core/ports";
import { RelayError } from "../../http";
import type { Message, Sender } from "../../types";
import { type PgTransactionClient, withOccRetry } from "./dsql-client";

const readers = {
  grok: { opposite: "muse", readColumn: "read_by_grok" },
  muse: { opposite: "grok", readColumn: "read_by_muse" },
} as const;

function toSafeNumber(value: unknown, field: string): number {
  const num = typeof value === "bigint" ? Number(value) : Number(value);
  if (!Number.isSafeInteger(num)) throw new Error(`unsafe_integer_${field}`);
  return num;
}

/**
 * PostgreSQL / Aurora DSQL implementation of MuseRepository (R1, R12, R13).
 * - Uses muse_counters in the same transaction as INSERT INTO messages so commit order == ID order (R12).
 * - Uses snapshot_max_id in listMessages so since + up_to_id never skips concurrent inserts (R12).
 * - Retries SQLSTATE 40001 / OC000 / OC001 from BEGIN with jitter (R13).
 * - Bounded cleanupBatch (<= 2500 rows/tx, below DSQL 3000 row limit, R13).
 */
export class PgMuseRepository implements MuseRepository {
  constructor(
    private readonly client: PgTransactionClient,
    private readonly occOptions: { maxAttempts?: number; baseDelayMs?: number } = {},
  ) {}

  async postMessageAtomic(input: PostMessageInput): Promise<PostMessageResult> {
    return withOccRetry(
      () =>
        this.client.transaction(async (tx) => {
          if (input.idempotencyKey) {
            const existing = await tx.query<{ message_id: string | number; thread_id: string; hop_count: number }>(
              "SELECT message_id, thread_id, hop_count FROM idempotency_keys WHERE sender = $1 AND key = $2",
              [input.sender, input.idempotencyKey],
            );
            const row = existing.rows[0];
            if (row) {
              return {
                posted: {
                  id: toSafeNumber(row.message_id, "message_id"),
                  thread_id: row.thread_id,
                  hop_count: Number(row.hop_count),
                },
                replayed: true,
              };
            }
          }

          // 1. Check rate limit (5/min, 30/hr)
          const rateRes = await tx.query<{ minute_cnt: string | number; hour_cnt: string | number }>(
            `SELECT
               COALESCE(SUM(CASE WHEN created_at > $1 THEN 1 ELSE 0 END), 0) AS minute_cnt,
               COUNT(*) AS hour_cnt
             FROM rate_limits
             WHERE sender = $2 AND created_at > $3`,
            [input.minuteAgoMs, input.sender, input.hourAgoMs],
          );
          const minuteCnt = Number(rateRes.rows[0]?.minute_cnt ?? 0);
          const hourCnt = Number(rateRes.rows[0]?.hour_cnt ?? 0);
          if (minuteCnt >= 5 || hourCnt >= 30) {
            throw new RelayError(429, "rate_limit_exceeded");
          }

          // 2. Upsert thread and check max_hops
          const threadRes = await tx.query<{ hop_count: number }>(
            `INSERT INTO threads (id, hop_count, created_at, updated_at)
             VALUES ($1, 1, $2, $3)
             ON CONFLICT (id) DO UPDATE
               SET hop_count = threads.hop_count + 1, updated_at = EXCLUDED.updated_at
               WHERE threads.hop_count < threads.max_hops
             RETURNING hop_count`,
            [input.threadId, input.createdAt, input.createdAt],
          );
          const hopCount = threadRes.rows[0]?.hop_count;
          if (hopCount === undefined) {
            throw new RelayError(429, "max_hops_exceeded");
          }

          // 3. Allocate monotonic message ID inside the SAME transaction (R12)
          const counterRes = await tx.query<{ last_id: string | number }>(
            "UPDATE muse_counters SET last_id = last_id + 1 WHERE name = 'messages' RETURNING last_id",
          );
          const messageId = toSafeNumber(counterRes.rows[0]?.last_id, "last_id");

          // 4. Insert message + rate_limit
          await tx.query(
            "INSERT INTO messages (id, thread_id, sender, body, created_at) VALUES ($1, $2, $3, $4, $5)",
            [messageId, input.threadId, input.sender, input.text, input.createdAt],
          );
          await tx.query(
            "INSERT INTO rate_limits (id, sender, created_at) VALUES ($1, $2, $3)",
            [crypto.randomUUID(), input.sender, input.timestampMs],
          );

          // 5. Idempotency key (R4)
          if (input.idempotencyKey) {
            await tx.query(
              `INSERT INTO idempotency_keys (sender, key, message_id, thread_id, hop_count, created_at)
               VALUES ($1, $2, $3, $4, $5, $6)
               ON CONFLICT (sender, key) DO NOTHING`,
              [input.sender, input.idempotencyKey, messageId, input.threadId, hopCount, input.createdAt],
            );
          }

          // 6. Transactional outbox (R6)
          if (input.outbox) {
            const payload = JSON.stringify({
              event: "muse.message.created",
              thread_id: input.threadId,
              message_id: messageId,
              created_at: input.createdAt,
            });
            await tx.query(
              `INSERT INTO delivery_outbox (
                 id, event_id, destination_type, destination_url, payload_json,
                 idempotency_key, status, attempts, max_attempts, next_attempt_at,
                 expires_at, created_at, updated_at
               ) VALUES ($1, $2, 'grok_webhook', $3, $4, $5, 'pending', 0, 5, $6, $7, $8, $9)`,
              [
                input.outbox.id,
                input.outbox.eventId,
                input.outbox.destinationUrl,
                payload,
                input.outbox.eventId,
                input.createdAt,
                input.outbox.expiresAt,
                input.createdAt,
                input.createdAt,
              ],
            );
          }

          return {
            posted: { id: messageId, thread_id: input.threadId, hop_count: Number(hopCount) },
            replayed: false,
            outboxId: input.outbox?.id,
          };
        }),
      this.occOptions,
    );
  }

  async listMessages(input: ListMessagesInput): Promise<ListMessagesResult> {
    const { opposite, readColumn } = readers[input.sender];
    return this.client.transaction(async (tx) => {
      const snap = await tx.query<{ max_id: string | number }>("SELECT COALESCE(MAX(id), 0) AS max_id FROM messages");
      const snapshotMaxId = toSafeNumber(snap.rows[0]?.max_id ?? 0, "snapshot_max_id");

      const filters = ["sender = $1", "id > $2", "id <= $3"];
      const params: unknown[] = [opposite, input.since, snapshotMaxId];
      let idx = 4;
      if (input.thread_id !== undefined) {
        filters.push(`thread_id = $${idx++}`);
        params.push(input.thread_id);
      }
      if (input.unread_only) {
        filters.push(`${readColumn} = 0`);
      }
      params.push(input.limit);

      const res = await tx.query<{ id: string | number; thread_id: string; sender: Sender; text: string; created_at: string }>(
        `SELECT id, thread_id, sender, body AS text, created_at
         FROM messages
         WHERE ${filters.join(" AND ")}
         ORDER BY id ASC
         LIMIT $${idx}`,
        params,
      );
      return {
        messages: res.rows.map((r) => ({
          id: toSafeNumber(r.id, "id"),
          thread_id: r.thread_id,
          sender: r.sender,
          text: r.text,
          created_at: r.created_at,
        })),
        snapshot_max_id: snapshotMaxId,
      };
    });
  }

  async ackMessages(sender: Sender, upToId: number): Promise<number> {
    const { opposite, readColumn } = readers[sender];
    return withOccRetry(
      async () => {
        const res = await this.client.query(
          `UPDATE messages SET ${readColumn} = 1 WHERE sender = $1 AND ${readColumn} = 0 AND id <= $2`,
          [opposite, upToId],
        );
        return res.rowCount ?? 0;
      },
      this.occOptions,
    );
  }

  async getSignal(): Promise<SignalSummary> {
    const res = await this.client.query<{ unread: string | number; latest_id: string | number; latest_at: string | null }>(
      `WITH unread_grok AS (SELECT id, created_at FROM messages WHERE sender = 'grok' AND read_by_muse = 0)
       SELECT (SELECT COUNT(*) FROM unread_grok) AS unread,
              COALESCE((SELECT id FROM unread_grok ORDER BY id DESC LIMIT 1), 0) AS latest_id,
              (SELECT created_at FROM unread_grok ORDER BY id DESC LIMIT 1) AS latest_at`,
    );
    const row = res.rows[0];
    if (!row) throw new Error("signal_query_failed");
    const unread = Number(row.unread);
    return {
      has_unread: unread > 0,
      unread,
      latest_id: toSafeNumber(row.latest_id, "latest_id"),
      latest_at: row.latest_at,
    };
  }

  async findReplyAfter(threadId: string, afterId: number): Promise<Message | null> {
    const res = await this.client.query<{ id: string | number; thread_id: string; sender: Sender; text: string; created_at: string }>(
      `SELECT id, thread_id, sender, body AS text, created_at
       FROM messages
       WHERE thread_id = $1 AND sender = 'grok' AND id > $2
       ORDER BY id ASC LIMIT 1`,
      [threadId, afterId],
    );
    const row = res.rows[0];
    if (!row) return null;
    return {
      id: toSafeNumber(row.id, "id"),
      thread_id: row.thread_id,
      sender: row.sender,
      text: row.text,
      created_at: row.created_at,
    };
  }

  async claimPendingOutbox(limit: number, nowIso: string, onlyId?: string): Promise<OutboxRecord[]> {
    if (onlyId) {
      const res = await this.client.query<OutboxRecord>(
        "SELECT * FROM delivery_outbox WHERE id = $1 AND status = 'pending' AND next_attempt_at <= $2",
        [onlyId, nowIso],
      );
      return res.rows;
    }
    const res = await this.client.query<OutboxRecord>(
      "SELECT * FROM delivery_outbox WHERE status = 'pending' AND next_attempt_at <= $1 ORDER BY created_at ASC LIMIT $2",
      [nowIso, limit],
    );
    return res.rows;
  }

  async getOutboxById(id: string): Promise<OutboxRecord | null> {
    const res = await this.client.query<OutboxRecord>("SELECT * FROM delivery_outbox WHERE id = $1", [id]);
    return res.rows[0] ?? null;
  }

  async markOutboxDelivered(id: string, httpStatus: number, nowIso: string): Promise<void> {
    await withOccRetry(
      () =>
        this.client.query(
          "UPDATE delivery_outbox SET status = 'delivered', attempts = attempts + 1, last_http_status = $1, last_error = NULL, updated_at = $2 WHERE id = $3",
          [httpStatus, nowIso, id],
        ),
      this.occOptions,
    );
  }

  async markOutboxRetry(id: string, attempts: number, nextAttemptAt: string, httpStatus: number | null, errorCode: string, nowIso: string): Promise<void> {
    await withOccRetry(
      () =>
        this.client.query(
          "UPDATE delivery_outbox SET status = 'pending', attempts = $1, next_attempt_at = $2, last_http_status = $3, last_error = $4, updated_at = $5 WHERE id = $6",
          [attempts, nextAttemptAt, httpStatus, errorCode, nowIso, id],
        ),
      this.occOptions,
    );
  }

  async markOutboxDead(id: string, attempts: number, httpStatus: number | null, errorCode: string, nowIso: string): Promise<void> {
    await withOccRetry(
      () =>
        this.client.query(
          "UPDATE delivery_outbox SET status = 'dead', attempts = $1, last_http_status = $2, last_error = $3, updated_at = $4 WHERE id = $5",
          [attempts, httpStatus, errorCode, nowIso, id],
        ),
      this.occOptions,
    );
  }

  async countPendingOutbox(): Promise<number> {
    const res = await this.client.query<{ cnt: string | number }>("SELECT COUNT(*) AS cnt FROM delivery_outbox WHERE status = 'pending'");
    return Number(res.rows[0]?.cnt ?? 0);
  }

  async cleanupBatch(cutoffIso: string, rateLimitCutoffMs: number, batchSize = 500): Promise<CleanupResult> {
    const bounded = Math.min(2500, Math.max(1, batchSize));
    return withOccRetry(
      () =>
        this.client.transaction(async (tx) => {
          const m = await tx.query(
            "DELETE FROM messages WHERE id IN (SELECT id FROM messages WHERE created_at < $1 ORDER BY id ASC LIMIT $2)",
            [cutoffIso, bounded],
          );
          const r = await tx.query(
            "DELETE FROM rate_limits WHERE id IN (SELECT id FROM rate_limits WHERE created_at < $1 ORDER BY id ASC LIMIT $2)",
            [rateLimitCutoffMs, bounded],
          );
          const t = await tx.query(
            `DELETE FROM threads WHERE id IN (
               SELECT id FROM threads WHERE updated_at < $1
               AND NOT EXISTS (SELECT 1 FROM messages WHERE messages.thread_id = threads.id)
               LIMIT $2
             )`,
            [cutoffIso, bounded],
          );
          const o = await tx.query(
            "DELETE FROM delivery_outbox WHERE id IN (SELECT id FROM delivery_outbox WHERE status IN ('delivered', 'dead') AND updated_at < $1 LIMIT $2)",
            [cutoffIso, bounded],
          );
          return {
            messagesDeleted: m.rowCount ?? 0,
            rateLimitsDeleted: r.rowCount ?? 0,
            threadsDeleted: t.rowCount ?? 0,
            outboxDeleted: o.rowCount ?? 0,
          };
        }),
      this.occOptions,
    );
  }
}
