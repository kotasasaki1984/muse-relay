import { createHash } from "node:crypto";
import { type PgTransactionClient, withOccRetry } from "./dsql-client";
import type {
  AckResult,
  CleanupResult,
  ListMessagesInput,
  ListMessagesResult,
  MessageRecord,
  MuseRepository,
  OutboxRecord,
  PostMessageInput,
  PostMessageResult,
  Sender,
  ThreadRecord,
} from "./ports";

function toSafeInt(v: unknown, field: string): number {
  const n = typeof v === "number" ? v : Number(v);
  if (!Number.isSafeInteger(n)) throw new Error(`Non-safe integer in ${field}: ${String(v)}`);
  return n;
}

function computePayloadHash(threadId: string, sender: Sender, body: string): string {
  return createHash("sha256").update(JSON.stringify({ threadId, sender, body }), "utf8").digest("hex");
}

function mapMessage(row: Record<string, unknown>): MessageRecord {
  return {
    id: toSafeInt(row.id, "messages.id"),
    thread_id: String(row.thread_id),
    sender: String(row.sender) as Sender,
    body: String(row.body),
    created_at: String(row.created_at),
    acked_at: row.acked_at === null || row.acked_at === undefined ? null : String(row.acked_at),
  };
}

function mapOutbox(row: Record<string, unknown>): OutboxRecord {
  return {
    id: String(row.id),
    event_id: String(row.event_id),
    destination_url: String(row.destination_url),
    payload_json: String(row.payload_json),
    status: String(row.status) as OutboxRecord["status"],
    attempts: toSafeInt(row.attempts, "delivery_outbox.attempts"),
    next_attempt_at: String(row.next_attempt_at),
    lease_owner: row.lease_owner ? String(row.lease_owner) : null,
    lease_until: row.lease_until ? String(row.lease_until) : null,
    last_error: row.last_error ? String(row.last_error) : null,
    created_at: String(row.created_at),
    updated_at: String(row.updated_at),
    expires_at: String(row.expires_at),
  };
}

export class PgMuseRepository implements MuseRepository {
  constructor(private readonly db: PgTransactionClient) {}

  async postMessage(input: PostMessageInput): Promise<PostMessageResult> {
    const payloadHash = computePayloadHash(input.threadId, input.sender, input.body);

    return withOccRetry(() =>
      this.db.transaction(async (tx) => {
        // M3: Check idempotency key inside the SAME transaction before any write
        if (input.idempotencyKey) {
          const existing = await tx.query<{ payload_hash: string; message_id: string | number }>(
            "SELECT payload_hash, message_id FROM idempotency_keys WHERE sender = $1 AND key = $2",
            [input.sender, input.idempotencyKey],
          );
          const row = existing.rows[0];
          if (row) {
            if (row.payload_hash !== payloadHash) {
              return { ok: false, reason: "idempotency_conflict" } as const;
            }
            const msgRes = await tx.query("SELECT * FROM messages WHERE id = $1", [
              toSafeInt(row.message_id, "idempotency_keys.message_id"),
            ]);
            const msgRow = msgRes.rows[0];
            if (msgRow) {
              return { ok: true, message: mapMessage(msgRow), replayed: true, outboxId: null } as const;
            }
          }
        }

        // Rate limit check inside TX; if exceeded, return immediately (0 side effects)
        const countRes = await tx.query<{ cnt: string | number }>(
          "SELECT COUNT(*) AS cnt FROM rate_limits WHERE sender = $1 AND created_at >= $2",
          [input.sender, input.rateLimitWindowStartIso],
        );
        const cnt = toSafeInt(countRes.rows[0]?.cnt ?? 0, "rate_limits.cnt");
        if (cnt >= input.rateLimitMax) {
          return { ok: false, reason: "rate_limited" } as const;
        }

        // Record rate limit hit
        await tx.query("INSERT INTO rate_limits (id, sender, created_at) VALUES ($1, $2, $3)", [
          `rl_${crypto.randomUUID()}`,
          input.sender,
          input.nowIso,
        ]);

        // Monotonic message ID counter (R11/R12)
        await tx.query(
          "INSERT INTO muse_counters (name, next_val) VALUES ('messages', 0) ON CONFLICT (name) DO NOTHING",
        );
        const ctr = await tx.query<{ next_val: string | number }>(
          "UPDATE muse_counters SET next_val = next_val + 1 WHERE name = 'messages' RETURNING next_val",
        );
        const messageId = toSafeInt(ctr.rows[0]?.next_val, "muse_counters.next_val");

        // Upsert thread
        await tx.query(
          `INSERT INTO threads (id, created_at, updated_at) VALUES ($1, $2, $2)
           ON CONFLICT (id) DO UPDATE SET updated_at = EXCLUDED.updated_at`,
          [input.threadId, input.nowIso],
        );

        // Insert message
        await tx.query(
          "INSERT INTO messages (id, thread_id, sender, body, created_at, acked_at) VALUES ($1, $2, $3, $4, $5, NULL)",
          [messageId, input.threadId, input.sender, input.body, input.nowIso],
        );

        // Atomically insert idempotency key with payload_hash + expires_at (M3/M6)
        if (input.idempotencyKey) {
          const ins = await tx.query<{ key: string }>(
            `INSERT INTO idempotency_keys (sender, key, payload_hash, message_id, created_at, expires_at)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (sender, key) DO NOTHING
             RETURNING key`,
            [
              input.sender,
              input.idempotencyKey,
              payloadHash,
              messageId,
              input.nowIso,
              input.idempotencyExpiresAtIso ?? input.nowIso,
            ],
          );
          if (ins.rows.length === 0) {
            // Concurrent race on same key -> abort & retry under OCC
            throw Object.assign(new Error("idempotency key concurrent conflict"), { code: "40001" });
          }
        }

        // Atomically insert outbox row with exact messageId (M3/R6)
        let outboxId: string | null = null;
        if (input.outbox) {
          outboxId = input.outbox.id;
          const payloadJson = input.outbox.payloadBuilder(messageId);
          await tx.query(
            `INSERT INTO delivery_outbox (
              id, event_id, destination_url, payload_json, status, attempts,
              next_attempt_at, lease_owner, lease_until, last_error, created_at, updated_at, expires_at
            ) VALUES ($1, $2, $3, $4, 'pending', 0, $5, NULL, NULL, NULL, $5, $5, $6)`,
            [
              input.outbox.id,
              input.outbox.eventId,
              input.outbox.destinationUrl,
              payloadJson,
              input.nowIso,
              input.outbox.expiresAtIso,
            ],
          );
        }

        return {
          ok: true,
          replayed: false,
          outboxId,
          message: {
            id: messageId,
            thread_id: input.threadId,
            sender: input.sender,
            body: input.body,
            created_at: input.nowIso,
            acked_at: null,
          },
        } as const;
      }),
    );
  }

  async listMessages(input: ListMessagesInput): Promise<ListMessagesResult> {
    return this.db.transaction(async (tx) => {
      const thRes = await tx.query("SELECT id, created_at, updated_at FROM threads WHERE id = $1", [input.threadId]);
      const th = thRes.rows[0]
        ? ({
            id: String(thRes.rows[0].id),
            created_at: String(thRes.rows[0].created_at),
            updated_at: String(thRes.rows[0].updated_at),
          } satisfies ThreadRecord)
        : null;

      const maxRes = await tx.query<{ max_id: string | number | null }>(
        "SELECT COALESCE(MAX(id), 0) AS max_id FROM messages WHERE thread_id = $1",
        [input.threadId],
      );
      const snapshotMaxId = toSafeInt(maxRes.rows[0]?.max_id ?? 0, "messages.max_id");

      const msgRes = await tx.query(
        input.unackedOnly
          ? "SELECT * FROM messages WHERE thread_id = $1 AND id > $2 AND acked_at IS NULL ORDER BY id ASC LIMIT $3"
          : "SELECT * FROM messages WHERE thread_id = $1 AND id > $2 ORDER BY id ASC LIMIT $3",
        [input.threadId, input.sinceId, input.limit],
      );
      const messages = msgRes.rows.map(mapMessage);
      // M6: cursor is the LAST RETURNED message ID (never jumps to snapshotMaxId and skips unread rows!)
      const lastReturned = messages[messages.length - 1];
      const nextCursorId = lastReturned ? lastReturned.id : input.sinceId;

      return { thread: th, messages, nextCursorId, snapshotMaxId };
    });
  }

  async ackMessages(threadId: string, upToId: number, nowIso: string, maxRows = 500): Promise<AckResult> {
    return withOccRetry(() =>
      this.db.transaction(async (tx) => {
        // R12/M6: Bound upToId to actual MAX(id) in this thread (never ack future/unreceived IDs)
        const maxRes = await tx.query<{ max_id: string | number | null }>(
          "SELECT COALESCE(MAX(id), 0) AS max_id FROM messages WHERE thread_id = $1",
          [threadId],
        );
        const actualMax = toSafeInt(maxRes.rows[0]?.max_id ?? 0, "messages.max_id");
        const effectiveUpToId = Math.min(upToId, actualMax);
        if (effectiveUpToId <= 0) {
          return { acked: 0, effectiveUpToId: 0, truncated: false };
        }

        const idsRes = await tx.query<{ id: string | number }>(
          "SELECT id FROM messages WHERE thread_id = $1 AND id <= $2 AND acked_at IS NULL ORDER BY id ASC LIMIT $3",
          [threadId, effectiveUpToId, maxRows + 1],
        );
        const truncated = idsRes.rows.length > maxRows;
        const targetIds = idsRes.rows.slice(0, maxRows).map((r) => toSafeInt(r.id, "messages.id"));
        if (targetIds.length === 0) {
          return { acked: 0, effectiveUpToId, truncated: false };
        }

        const upd = await tx.query(
          "UPDATE messages SET acked_at = $1 WHERE id = ANY($2::bigint[]) AND acked_at IS NULL",
          [nowIso, targetIds],
        );
        return { acked: upd.rowCount ?? targetIds.length, effectiveUpToId, truncated };
      }),
    );
  }

  async getLatestMessage(threadId: string): Promise<MessageRecord | null> {
    const res = await this.db.query(
      "SELECT * FROM messages WHERE thread_id = $1 ORDER BY id DESC LIMIT 1",
      [threadId],
    );
    return res.rows[0] ? mapMessage(res.rows[0]) : null;
  }

  async listThreads(limit: number): Promise<ThreadRecord[]> {
    const res = await this.db.query(
      "SELECT id, created_at, updated_at FROM threads ORDER BY updated_at DESC LIMIT $1",
      [limit],
    );
    return res.rows.map((r) => ({
      id: String(r.id),
      created_at: String(r.created_at),
      updated_at: String(r.updated_at),
    }));
  }

  /**
   * M4/D4: Atomic conditional lease acquisition (mutual exclusion across concurrent workers).
   */
  async claimDueOutbox(
    limit: number,
    nowIso: string,
    leaseOwner: string,
    leaseSeconds: number,
  ): Promise<OutboxRecord[]> {
    const leaseUntilIso = new Date(Date.parse(nowIso) + leaseSeconds * 1000).toISOString();
    return withOccRetry(() =>
      this.db.transaction(async (tx) => {
        const cand = await tx.query<{ id: string }>(
          `SELECT id FROM delivery_outbox
           WHERE (status = 'pending' AND next_attempt_at <= $1)
              OR (status = 'in_flight' AND lease_until <= $1)
           ORDER BY next_attempt_at ASC
           LIMIT $2`,
          [nowIso, limit],
        );
        const claimed: OutboxRecord[] = [];
        for (const row of cand.rows) {
          const upd = await tx.query(
            `UPDATE delivery_outbox
             SET status = 'in_flight', lease_owner = $1, lease_until = $2, updated_at = $3
             WHERE id = $4
               AND ((status = 'pending' AND next_attempt_at <= $3)
                 OR (status = 'in_flight' AND lease_until <= $3))
             RETURNING *`,
            [leaseOwner, leaseUntilIso, nowIso, row.id],
          );
          if (upd.rows[0]) claimed.push(mapOutbox(upd.rows[0]));
        }
        return claimed;
      }),
    );
  }

  async claimOutboxById(
    id: string,
    nowIso: string,
    leaseOwner: string,
    leaseSeconds: number,
  ): Promise<OutboxRecord | null> {
    const leaseUntilIso = new Date(Date.parse(nowIso) + leaseSeconds * 1000).toISOString();
    return withOccRetry(() =>
      this.db.transaction(async (tx) => {
        // M4: respects next_attempt_at due time AND atomic lease!
        const upd = await tx.query(
          `UPDATE delivery_outbox
           SET status = 'in_flight', lease_owner = $1, lease_until = $2, updated_at = $3
           WHERE id = $4
             AND ((status = 'pending' AND next_attempt_at <= $3)
               OR (status = 'in_flight' AND lease_until <= $3))
           RETURNING *`,
          [leaseOwner, leaseUntilIso, nowIso, id],
        );
        return upd.rows[0] ? mapOutbox(upd.rows[0]) : null;
      }),
    );
  }

  /** M4: Conditional CAS — only active lease owner can mark delivered. */
  async markOutboxDelivered(id: string, leaseOwner: string, nowIso: string): Promise<boolean> {
    return withOccRetry(() =>
      this.db.transaction(async (tx) => {
        const res = await tx.query(
          `UPDATE delivery_outbox
           SET status = 'delivered', lease_owner = NULL, lease_until = NULL, last_error = NULL, updated_at = $1
           WHERE id = $2 AND status = 'in_flight' AND lease_owner = $3
           RETURNING id`,
          [nowIso, id, leaseOwner],
        );
        return res.rows.length === 1;
      }),
    );
  }

  /** M4: Conditional CAS — stale worker CANNOT overwrite delivered -> pending! */
  async markOutboxRetry(
    id: string,
    leaseOwner: string,
    attempts: number,
    nextAttemptAtIso: string,
    lastError: string,
    nowIso: string,
  ): Promise<boolean> {
    return withOccRetry(() =>
      this.db.transaction(async (tx) => {
        const res = await tx.query(
          `UPDATE delivery_outbox
           SET status = 'pending', attempts = $1, next_attempt_at = $2,
               lease_owner = NULL, lease_until = NULL, last_error = $3, updated_at = $4
           WHERE id = $5 AND status = 'in_flight' AND lease_owner = $6
           RETURNING id`,
          [attempts, nextAttemptAtIso, lastError, nowIso, id, leaseOwner],
        );
        return res.rows.length === 1;
      }),
    );
  }

  async markOutboxDead(
    id: string,
    leaseOwner: string,
    attempts: number,
    lastError: string,
    nowIso: string,
  ): Promise<boolean> {
    return withOccRetry(() =>
      this.db.transaction(async (tx) => {
        const res = await tx.query(
          `UPDATE delivery_outbox
           SET status = 'dead', attempts = $1, lease_owner = NULL, lease_until = NULL,
               last_error = $2, updated_at = $3
           WHERE id = $4 AND status = 'in_flight' AND lease_owner = $5
           RETURNING id`,
          [attempts, lastError, nowIso, id, leaseOwner],
        );
        return res.rows.length === 1;
      }),
    );
  }

  /**
   * M6/R20: Strictly bounded cleanup across ALL 4 tables so total mutated rows per TX <= maxTotalRows (default 500 << DSQL 3,000 limit).
   * Includes expired idempotency_keys AND expired pending/dead/delivered delivery_outbox rows.
   */
  async cleanupBounded(
    cutoffs: { messageCutoffIso: string; rateLimitCutoffIso: string; outboxCutoffIso: string; nowIso: string },
    maxTotalRows = 500,
  ): Promise<CleanupResult> {
    return withOccRetry(() =>
      this.db.transaction(async (tx) => {
        let remaining = Math.max(1, Math.min(maxTotalRows, 500));
        let truncated = false;

        // 1. Old messages
        let deletedMessages = 0;
        if (remaining > 0) {
          const rows = await tx.query<{ id: string | number }>(
            "SELECT id FROM messages WHERE created_at < $1 ORDER BY id ASC LIMIT $2",
            [cutoffs.messageCutoffIso, remaining + 1],
          );
          if (rows.rows.length > remaining) truncated = true;
          const ids = rows.rows.slice(0, remaining).map((r) => toSafeInt(r.id, "messages.id"));
          if (ids.length > 0) {
            await tx.query("DELETE FROM messages WHERE id = ANY($1::bigint[])", [ids]);
            deletedMessages = ids.length;
            remaining -= ids.length;
          }
        }

        // 2. Old rate_limits
        let deletedRateLimits = 0;
        if (remaining > 0) {
          const rows = await tx.query<{ id: string }>(
            "SELECT id FROM rate_limits WHERE created_at < $1 ORDER BY created_at ASC LIMIT $2",
            [cutoffs.rateLimitCutoffIso, remaining + 1],
          );
          if (rows.rows.length > remaining) truncated = true;
          const ids = rows.rows.slice(0, remaining).map((r) => r.id);
          if (ids.length > 0) {
            await tx.query("DELETE FROM rate_limits WHERE id = ANY($1::text[])", [ids]);
            deletedRateLimits = ids.length;
            remaining -= ids.length;
          }
        }

        // 3. Delivered/dead/expired delivery_outbox
        let deletedOutbox = 0;
        if (remaining > 0) {
          const rows = await tx.query<{ id: string }>(
            `SELECT id FROM delivery_outbox
             WHERE (status IN ('delivered', 'dead') AND updated_at < $1)
                OR expires_at < $2
             ORDER BY updated_at ASC
             LIMIT $3`,
            [cutoffs.outboxCutoffIso, cutoffs.nowIso, remaining + 1],
          );
          if (rows.rows.length > remaining) truncated = true;
          const ids = rows.rows.slice(0, remaining).map((r) => r.id);
          if (ids.length > 0) {
            await tx.query("DELETE FROM delivery_outbox WHERE id = ANY($1::text[])", [ids]);
            deletedOutbox = ids.length;
            remaining -= ids.length;
          }
        }

        // 4. Expired idempotency_keys (M6)
        let deletedIdempotencyKeys = 0;
        if (remaining > 0) {
          const rows = await tx.query<{ sender: string; key: string }>(
            "SELECT sender, key FROM idempotency_keys WHERE expires_at < $1 ORDER BY expires_at ASC LIMIT $2",
            [cutoffs.nowIso, remaining + 1],
          );
          if (rows.rows.length > remaining) truncated = true;
          const targets = rows.rows.slice(0, remaining);
          for (const t of targets) {
            await tx.query("DELETE FROM idempotency_keys WHERE sender = $1 AND key = $2", [t.sender, t.key]);
            deletedIdempotencyKeys += 1;
            remaining -= 1;
          }
        }

        const totalDeleted = deletedMessages + deletedRateLimits + deletedOutbox + deletedIdempotencyKeys;
        return {
          deletedMessages,
          deletedRateLimits,
          deletedOutbox,
          deletedIdempotencyKeys,
          totalDeleted,
          truncated,
        };
      }),
    );
  }

  async countPendingOutbox(): Promise<number> {
    const res = await this.db.query<{ cnt: string | number }>(
      "SELECT COUNT(*) AS cnt FROM delivery_outbox WHERE status IN ('pending', 'in_flight')",
    );
    return toSafeInt(res.rows[0]?.cnt ?? 0, "delivery_outbox.cnt");
  }
}
