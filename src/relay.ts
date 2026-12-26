import { sensitiveCategory } from "./guard";
import { isObject, RelayError } from "./http";
import { rateExceeded, rateWindow } from "./rate-limit";
import type { Env, Message, PostedMessage, Sender } from "./types";
import { notifyGrok } from "./webhook";

const messageColumns = "id, thread_id, sender, body AS text, created_at";

export interface ListOptions {
  thread_id?: string;
  since: number;
  unread_only: boolean;
  limit: number;
}

const readers = {
  grok: { opposite: "muse", readColumn: "read_by_grok" },
  muse: { opposite: "grok", readColumn: "read_by_muse" },
} as const;

function threadId(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "string" || !value.trim()) throw new RelayError(400, "invalid_thread_id");
  return value;
}

export function listOptions(input: Record<string, unknown>): ListOptions {
  const { since = 0, limit = 20, unread_only = false } = input;
  if (typeof since !== "number" || !Number.isSafeInteger(since) || since < 0) {
    throw new RelayError(400, "invalid_since");
  }
  if (typeof limit !== "number" || !Number.isSafeInteger(limit)) throw new RelayError(400, "invalid_limit");
  if (typeof unread_only !== "boolean") throw new RelayError(400, "invalid_unread_only");
  return { thread_id: threadId(input.thread_id), since, unread_only, limit: Math.min(20, Math.max(1, limit)) };
}

export async function postMessage(
  env: Env,
  ctx: Pick<ExecutionContext, "waitUntil">,
  sender: Sender,
  input: unknown,
  now: Date,
  fetchImpl: typeof fetch,
): Promise<PostedMessage> {
  if (!isObject(input) || typeof input.text !== "string" || !input.text.trim()) {
    throw new RelayError(400, "invalid_text");
  }
  const thread = threadId(input.thread_id) ?? crypto.randomUUID();
  if (sender === "grok") {
    const category = sensitiveCategory(input.text, env.BLOCKED_KEYWORDS);
    if (category) {
      console.log(JSON.stringify({ event: "message_blocked", sender, blocked_category: category }));
      throw new RelayError(400, "blocked_sensitive_content", category);
    }
  }

  const createdAt = now.toISOString();
  const timestamp = now.getTime();
  const [minuteAgo, hourAgo] = rateWindow(timestamp);
  const rateParams = [minuteAgo, sender, hourAgo] as const;
  // A D1 batch runs in one transaction. Each insert is conditional on the
  // preceding statement changing a row, so rejected posts leave no writes.
  const results = await env.DB.batch<{ id?: number; hop_count?: number; rate_exceeded?: number }>([
    env.DB.prepare(`
      WITH allowed AS (SELECT NOT (${rateExceeded}) AS allowed)
      INSERT INTO threads (id, hop_count, created_at, updated_at)
      SELECT ?, 1, ?, ? FROM allowed WHERE allowed
      ON CONFLICT (id) DO UPDATE SET hop_count = hop_count + 1, updated_at = excluded.updated_at
      WHERE threads.hop_count < threads.max_hops
      RETURNING hop_count
    `).bind(...rateParams, thread, createdAt, createdAt),
    env.DB.prepare(`
      INSERT INTO messages (thread_id, sender, body, created_at)
      SELECT ?, ?, ?, ? WHERE changes() = 1
      RETURNING id
    `).bind(thread, sender, input.text, createdAt),
    env.DB.prepare(`
      INSERT INTO rate_limits (sender, created_at)
      SELECT ?, ? WHERE changes() = 1
    `).bind(sender, timestamp),
    env.DB.prepare(`SELECT (${rateExceeded}) AS rate_exceeded`).bind(...rateParams),
  ]);

  const updated = results[0]?.results[0];
  const inserted = results[1]?.results[0];
  if (!updated) {
    if (results[3]?.results[0]?.rate_exceeded) throw new RelayError(429, "rate_limit_exceeded");
    throw new RelayError(429, "max_hops_exceeded");
  }

  if (inserted?.id === undefined || updated.hop_count === undefined) throw new Error();
  if (sender === "muse" && env.GROK_WEBHOOK_URL) {
    ctx.waitUntil(notifyGrok(env, { thread_id: thread, message_id: inserted.id, created_at: createdAt }, fetchImpl));
  }

  return { id: inserted.id, thread_id: thread, hop_count: updated.hop_count };
}

export async function listMessages(db: D1Database, sender: Sender, options: ListOptions) {
  const { opposite, readColumn } = readers[sender];
  const filters = ["sender = ?", "id > ?"];
  const bindings: (number | string)[] = [opposite, options.since];
  if (options.thread_id !== undefined) {
    filters.push("thread_id = ?");
    bindings.push(options.thread_id);
  }
  if (options.unread_only) filters.push(`${readColumn} = 0`);
  const { results } = await db.prepare(`
    SELECT ${messageColumns} FROM messages
    WHERE ${filters.join(" AND ")} ORDER BY id ASC LIMIT ?
  `).bind(...bindings, options.limit).all<Message>();
  return { messages: results };
}

export async function ackMessages(db: D1Database, sender: Sender, input: unknown) {
  const id = isObject(input) ? input.up_to_id : undefined;
  if (typeof id !== "number" || !Number.isSafeInteger(id) || id <= 0) {
    throw new RelayError(400, "invalid_up_to_id");
  }
  const { opposite, readColumn } = readers[sender];
  const { meta } = await db.prepare(`
    UPDATE messages SET ${readColumn} = 1
    WHERE sender = ? AND ${readColumn} = 0 AND id <= ?
  `).bind(opposite, id).run();
  return { ok: true, up_to_id: id, updated: meta.changes };
}

export async function museSignal(db: D1Database) {
  const result = await db.prepare(`
    WITH unread_grok AS (SELECT id, created_at FROM messages WHERE sender = 'grok' AND read_by_muse = 0)
    SELECT (SELECT COUNT(*) FROM unread_grok) AS unread,
           COALESCE((SELECT id FROM unread_grok ORDER BY id DESC LIMIT 1), 0) AS latest_id,
           (SELECT created_at FROM unread_grok ORDER BY id DESC LIMIT 1) AS latest_at
  `).first<{ unread: number; latest_id: number; latest_at: string | null }>();
  if (!result) throw new Error();
  const { unread, latest_id, latest_at } = result;
  return { has_unread: unread > 0, unread, latest_id, latest_at };
}

export async function waitForReply(
  db: D1Database,
  posted: PostedMessage,
  timeoutMs: number,
  intervalMs: number,
): Promise<Message | null> {
  const deadline = performance.now() + timeoutMs;
  const expired = Symbol();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<typeof expired>(resolve => {
    timer = setTimeout(() => resolve(expired), timeoutMs);
  });
  try {
    while (performance.now() < deadline) {
      const query = db.prepare(`
        SELECT ${messageColumns} FROM messages
        WHERE thread_id = ? AND sender = 'grok' AND id > ? ORDER BY id ASC LIMIT 1
      `).bind(posted.thread_id, posted.id).first<Message>();
      const reply = await Promise.race([query, timeout]);
      if (reply === expired) return null;
      if (reply) return reply;
      const delay = Math.min(intervalMs, deadline - performance.now());
      if (delay > 0) await new Promise(resolve => setTimeout(resolve, delay));
    }
    return null;
  } finally {
    clearTimeout(timer);
  }
}

export async function cleanup(db: D1Database, now: Date): Promise<void> {
  const cutoff = new Date(now.getTime() - 30 * 86_400_000).toISOString();
  await db.batch([
    db.prepare("DELETE FROM messages WHERE created_at < ?").bind(cutoff),
    db.prepare("DELETE FROM rate_limits WHERE created_at < ?").bind(now.getTime() - 7_200_000),
    db.prepare(`
      DELETE FROM threads WHERE updated_at < ?
      AND NOT EXISTS (SELECT 1 FROM messages WHERE messages.thread_id = threads.id)
    `).bind(cutoff),
  ]);
}
