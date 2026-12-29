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
import { rateExceeded } from "../../rate-limit";
import type { Message, Sender } from "../../types";

const messageColumns = "id, thread_id, sender, body AS text, created_at";

const readers = {
  grok: { opposite: "muse", readColumn: "read_by_grok" },
  muse: { opposite: "grok", readColumn: "read_by_muse" },
} as const;

export class D1MuseRepository implements MuseRepository {
  constructor(private readonly db: D1Database) {}

  async postMessageAtomic(input: PostMessageInput): Promise<PostMessageResult> {
    if (input.idempotencyKey) {
      const existing = await this.db
        .prepare("SELECT message_id, thread_id, hop_count FROM idempotency_keys WHERE sender = ? AND key = ?")
        .bind(input.sender, input.idempotencyKey)
        .first<{ message_id: number; thread_id: string; hop_count: number }>();
      if (existing) {
        return {
          posted: { id: existing.message_id, thread_id: existing.thread_id, hop_count: existing.hop_count },
          replayed: true,
        };
      }
    }

    const rateParams = [input.minuteAgoMs, input.sender, input.hourAgoMs] as const;
    const statements: D1PreparedStatement[] = [
      this.db.prepare(`
        WITH allowed AS (SELECT NOT (${rateExceeded}) AS allowed)
        INSERT INTO threads (id, hop_count, created_at, updated_at)
        SELECT ?, 1, ?, ? FROM allowed WHERE allowed
        ON CONFLICT (id) DO UPDATE SET hop_count = hop_count + 1, updated_at = excluded.updated_at
        WHERE threads.hop_count < threads.max_hops
        RETURNING hop_count
      `).bind(...rateParams, input.threadId, input.createdAt, input.createdAt),
      this.db.prepare(`
        INSERT INTO messages (thread_id, sender, body, created_at)
        SELECT ?, ?, ?, ? WHERE changes() = 1
        RETURNING id
      `).bind(input.threadId, input.sender, input.text, input.createdAt),
      this.db.prepare(`
        INSERT INTO rate_limits (sender, created_at)
        SELECT ?, ? WHERE changes() = 1
      `).bind(input.sender, input.timestampMs),
      this.db.prepare(`SELECT (${rateExceeded}) AS rate_exceeded`).bind(...rateParams),
    ];

    if (input.idempotencyKey) {
      statements.push(
        this.db.prepare(`
          INSERT OR IGNORE INTO idempotency_keys (sender, key, message_id, thread_id, hop_count, created_at)
          SELECT ?, ?, m.id, m.thread_id, t.hop_count, ?
          FROM messages m
          JOIN threads t ON t.id = m.thread_id
          WHERE m.id = last_insert_rowid() AND changes() = 1
        `).bind(input.sender, input.idempotencyKey, input.createdAt),
      );
    }

    if (input.outbox) {
      const payloadTemplate = JSON.stringify({
        event: "muse.message.created",
        thread_id: input.threadId,
        created_at: input.createdAt,
      });
      // Build final JSON with the actual inserted message_id inside the same transaction
      statements.push(
        this.db.prepare(`
          INSERT INTO delivery_outbox (
            id, event_id, destination_type, destination_url, payload_json,
            idempotency_key, status, attempts, max_attempts, next_attempt_at,
            expires_at, created_at, updated_at
          )
          SELECT
            ?, ?, 'grok_webhook', ?,
            json_insert(?, '$.message_id', m.id),
            ?, 'pending', 0, 5, ?, ?, ?, ?
          FROM messages m
          WHERE m.id = (SELECT MAX(id) FROM messages WHERE thread_id = ? AND sender = ? AND created_at = ?)
            AND EXISTS (SELECT 1 FROM threads WHERE id = ? AND updated_at = ?)
        `).bind(
          input.outbox.id,
          input.outbox.eventId,
          input.outbox.destinationUrl,
          payloadTemplate,
          input.outbox.eventId,
          input.createdAt,
          input.outbox.expiresAt,
          input.createdAt,
          input.createdAt,
          input.threadId,
          input.sender,
          input.createdAt,
          input.threadId,
          input.createdAt,
        ),
      );
    }

    const results = await this.db.batch<{ id?: number; hop_count?: number; rate_exceeded?: number }>(statements);
    const updated = results[0]?.results[0];
    const inserted = results[1]?.results[0];
    if (!updated) {
      if (results[3]?.results[0]?.rate_exceeded) throw new RelayError(429, "rate_limit_exceeded");
      throw new RelayError(429, "max_hops_exceeded");
    }
    if (inserted?.id === undefined || updated.hop_count === undefined) throw new Error("insert_failed");

    return {
      posted: { id: inserted.id, thread_id: input.threadId, hop_count: updated.hop_count },
      replayed: false,
      outboxId: input.outbox?.id,
    };
  }

  async listMessages(input: ListMessagesInput): Promise<ListMessagesResult> {
    const { opposite, readColumn } = readers[input.sender];
    const snap = await this.db
      .prepare("SELECT COALESCE(MAX(id), 0) AS max_id FROM messages")
      .first<{ max_id: number }>();
    const snapshotMaxId = snap?.max_id ?? 0;

    const filters = ["sender = ?", "id > ?", "id <= ?"];
    const bindings: (number | string)[] = [opposite, input.since, snapshotMaxId];
    if (input.thread_id !== undefined) {
      filters.push("thread_id = ?");
      bindings.push(input.thread_id);
    }
    if (input.unread_only) filters.push(`${readColumn} = 0`);

    const { results } = await this.db
      .prepare(`
        SELECT ${messageColumns} FROM messages
        WHERE ${filters.join(" AND ")} ORDER BY id ASC LIMIT ?
      `)
      .bind(...bindings, input.limit)
      .all<Message>();

    return { messages: results, snapshot_max_id: snapshotMaxId };
  }

  async ackMessages(sender: Sender, upToId: number): Promise<number> {
    const { opposite, readColumn } = readers[sender];
    const { meta } = await this.db
      .prepare(`
        UPDATE messages SET ${readColumn} = 1
        WHERE sender = ? AND ${readColumn} = 0 AND id <= ?
      `)
      .bind(opposite, upToId)
      .run();
    return meta.changes;
  }

  async getSignal(): Promise<SignalSummary> {
    const result = await this.db
      .prepare(`
        WITH unread_grok AS (SELECT id, created_at FROM messages WHERE sender = 'grok' AND read_by_muse = 0)
        SELECT (SELECT COUNT(*) FROM unread_grok) AS unread,
               COALESCE((SELECT id FROM unread_grok ORDER BY id DESC LIMIT 1), 0) AS latest_id,
               (SELECT created_at FROM unread_grok ORDER BY id DESC LIMIT 1) AS latest_at
      `)
      .first<{ unread: number; latest_id: number; latest_at: string | null }>();
    if (!result) throw new Error("signal_query_failed");
    const { unread, latest_id, latest_at } = result;
    return { has_unread: unread > 0, unread, latest_id, latest_at };
  }

  async findReplyAfter(threadId: string, afterId: number): Promise<Message | null> {
    return this.db
      .prepare(`
        SELECT ${messageColumns} FROM messages
        WHERE thread_id = ? AND sender = 'grok' AND id > ? ORDER BY id ASC LIMIT 1
      `)
      .bind(threadId, afterId)
      .first<Message>();
  }

  async claimPendingOutbox(limit: number, nowIso: string, onlyId?: string): Promise<OutboxRecord[]> {
    if (onlyId) {
      const row = await this.db
        .prepare("SELECT * FROM delivery_outbox WHERE id = ? AND status = 'pending' AND next_attempt_at <= ?")
        .bind(onlyId, nowIso)
        .first<OutboxRecord>();
      return row ? [row] : [];
    }
    const { results } = await this.db
      .prepare("SELECT * FROM delivery_outbox WHERE status = 'pending' AND next_attempt_at <= ? ORDER BY created_at ASC LIMIT ?")
      .bind(nowIso, limit)
      .all<OutboxRecord>();
    return results;
  }

  async getOutboxById(id: string): Promise<OutboxRecord | null> {
    return this.db.prepare("SELECT * FROM delivery_outbox WHERE id = ?").bind(id).first<OutboxRecord>();
  }

  async markOutboxDelivered(id: string, httpStatus: number, nowIso: string): Promise<void> {
    await this.db
      .prepare("UPDATE delivery_outbox SET status = 'delivered', attempts = attempts + 1, last_http_status = ?, last_error = NULL, updated_at = ? WHERE id = ?")
      .bind(httpStatus, nowIso, id)
      .run();
  }

  async markOutboxRetry(id: string, attempts: number, nextAttemptAt: string, httpStatus: number | null, errorCode: string, nowIso: string): Promise<void> {
    await this.db
      .prepare("UPDATE delivery_outbox SET status = 'pending', attempts = ?, next_attempt_at = ?, last_http_status = ?, last_error = ?, updated_at = ? WHERE id = ?")
      .bind(attempts, nextAttemptAt, httpStatus, errorCode, nowIso, id)
      .run();
  }

  async markOutboxDead(id: string, attempts: number, httpStatus: number | null, errorCode: string, nowIso: string): Promise<void> {
    await this.db
      .prepare("UPDATE delivery_outbox SET status = 'dead', attempts = ?, last_http_status = ?, last_error = ?, updated_at = ? WHERE id = ?")
      .bind(attempts, httpStatus, errorCode, nowIso, id)
      .run();
  }

  async countPendingOutbox(): Promise<number> {
    const row = await this.db
      .prepare("SELECT COUNT(*) AS cnt FROM delivery_outbox WHERE status = 'pending'")
      .first<{ cnt: number }>();
    return row?.cnt ?? 0;
  }

  async cleanupBatch(cutoffIso: string, rateLimitCutoffMs: number, batchSize = 500): Promise<CleanupResult> {
    const bounded = Math.min(2500, Math.max(1, batchSize));
    const res = await this.db.batch([
      this.db.prepare("DELETE FROM messages WHERE id IN (SELECT id FROM messages WHERE created_at < ? ORDER BY id ASC LIMIT ?)").bind(cutoffIso, bounded),
      this.db.prepare("DELETE FROM rate_limits WHERE id IN (SELECT id FROM rate_limits WHERE created_at < ? ORDER BY id ASC LIMIT ?)").bind(rateLimitCutoffMs, bounded),
      this.db.prepare(`
        DELETE FROM threads WHERE id IN (
          SELECT id FROM threads WHERE updated_at < ?
          AND NOT EXISTS (SELECT 1 FROM messages WHERE messages.thread_id = threads.id)
          LIMIT ?
        )
      `).bind(cutoffIso, bounded),
      this.db.prepare("DELETE FROM delivery_outbox WHERE id IN (SELECT id FROM delivery_outbox WHERE status IN ('delivered', 'dead') AND updated_at < ? LIMIT ?)").bind(cutoffIso, bounded),
    ]);
    return {
      messagesDeleted: res[0]?.meta.changes ?? 0,
      rateLimitsDeleted: res[1]?.meta.changes ?? 0,
      threadsDeleted: res[2]?.meta.changes ?? 0,
      outboxDeleted: res[3]?.meta.changes ?? 0,
    };
  }
}
