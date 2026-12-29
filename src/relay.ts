import { processOutboxBatch } from "./core/outbox";
import type { MuseConfig, MuseRepository, OutboxNotifier } from "./core/ports";
import { sensitiveCategory } from "./guard";
import { isObject, RelayError } from "./http";
import { rateWindow } from "./rate-limit";
import type { Message, PostedMessage, Sender } from "./types";

export const MAX_ASK_TIMEOUT_MS = 20_000; // R4: <= 20s to leave >= 5s headroom under HTTP API 30s limit
const OUTBOX_TTL_MS = 24 * 60 * 60 * 1000;

export interface ListOptions {
  thread_id?: string;
  since: number;
  unread_only: boolean;
  limit: number;
}

function threadId(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "string" || !value.trim()) throw new RelayError(400, "invalid_thread_id");
  return value;
}

export function assertWritable(config: Pick<MuseConfig, "WRITE_MODE">): void {
  if (config.WRITE_MODE === "readonly") {
    throw new RelayError(503, "write_frozen");
  }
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
  repo: MuseRepository,
  config: MuseConfig,
  sender: Sender,
  input: unknown,
  now: Date,
  options: {
    idempotencyKey?: string;
    scheduleBackground?: (task: Promise<unknown>) => void;
    outboxNotifier?: OutboxNotifier;
    fetchImpl?: typeof fetch;
    nowFn?: () => Date;
  } = {},
): Promise<PostedMessage> {
  assertWritable(config);
  if (!isObject(input) || typeof input.text !== "string" || !input.text.trim()) {
    throw new RelayError(400, "invalid_text");
  }
  const thread = threadId(input.thread_id) ?? crypto.randomUUID();
  if (sender === "grok") {
    const category = sensitiveCategory(input.text, config.BLOCKED_KEYWORDS);
    if (category) {
      console.log(JSON.stringify({ event: "message_blocked", sender, blocked_category: category }));
      throw new RelayError(400, "blocked_sensitive_content", category);
    }
  }

  const createdAt = now.toISOString();
  const timestamp = now.getTime();
  const [minuteAgo, hourAgo] = rateWindow(timestamp);
  const bodyIdemp = typeof input.idempotency_key === "string" && input.idempotency_key.trim()
    ? input.idempotency_key.trim()
    : undefined;
  const idempotencyKey = options.idempotencyKey?.trim() || bodyIdemp;

  const outbox =
    sender === "muse" && config.GROK_WEBHOOK_URL
      ? {
          id: `out_${crypto.randomUUID()}`,
          eventId: `evt_${crypto.randomUUID()}`,
          destinationUrl: config.GROK_WEBHOOK_URL,
          expiresAt: new Date(timestamp + OUTBOX_TTL_MS).toISOString(),
        }
      : undefined;

  const result = await repo.postMessageAtomic({
    sender,
    threadId: thread,
    text: input.text,
    createdAt,
    timestampMs: timestamp,
    minuteAgoMs: minuteAgo,
    hourAgoMs: hourAgo,
    idempotencyKey,
    outbox,
  });

  if (!result.replayed && result.outboxId) {
    if (options.outboxNotifier) {
      // AWS path: enqueue outbox ID to SQS after DB commit (DB row remains pending if SQS fails -> sweeper recovers)
      try {
        await options.outboxNotifier.enqueue(result.outboxId);
      } catch (err) {
        console.warn(JSON.stringify({ event: "outbox_enqueue_failed", error: err instanceof Error ? err.name : "unknown" }));
      }
    } else if (options.scheduleBackground && options.fetchImpl) {
      // Cloudflare Workers path: best-effort immediate delivery; failures remain pending in DB for cron/queue retry
      const outboxId = result.outboxId;
      const fetchImpl = options.fetchImpl;
      const nowFn = options.nowFn ?? (() => now);
      options.scheduleBackground(processOutboxBatch(repo, config, fetchImpl, nowFn, { limit: 1, onlyId: outboxId }));
    }
  }

  return result.posted;
}

export async function listMessages(repo: MuseRepository, sender: Sender, options: ListOptions) {
  return repo.listMessages({ sender, ...options });
}

export async function ackMessages(repo: MuseRepository, config: Pick<MuseConfig, "WRITE_MODE">, sender: Sender, input: unknown) {
  assertWritable(config);
  const id = isObject(input) ? input.up_to_id : undefined;
  if (typeof id !== "number" || !Number.isSafeInteger(id) || id <= 0) {
    throw new RelayError(400, "invalid_up_to_id");
  }
  const updated = await repo.ackMessages(sender, id);
  return { ok: true, up_to_id: id, updated };
}

export async function museSignal(repo: MuseRepository, config: Pick<MuseConfig, "SIGNAL_MINIMAL">) {
  const summary = await repo.getSignal();
  if (config.SIGNAL_MINIMAL === "true") {
    return { has_unread: summary.has_unread };
  }
  return summary;
}

export async function waitForReply(
  repo: MuseRepository,
  posted: PostedMessage,
  timeoutMs: number,
  intervalMs: number,
  requestDeadlineMs?: number,
): Promise<Message | null> {
  const clamped = Math.min(MAX_ASK_TIMEOUT_MS, Math.max(0, timeoutMs));
  const nowPerf = performance.now();
  const remainingFromRequest = requestDeadlineMs !== undefined ? Math.max(0, requestDeadlineMs - nowPerf) : clamped;
  const effectiveTimeoutMs = Math.min(clamped, remainingFromRequest);
  if (effectiveTimeoutMs <= 0) return null;

  const deadline = nowPerf + effectiveTimeoutMs;
  const expired = Symbol();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<typeof expired>((resolve) => {
    timer = setTimeout(() => resolve(expired), effectiveTimeoutMs);
  });
  try {
    while (performance.now() < deadline) {
      const query = repo.findReplyAfter(posted.thread_id, posted.id);
      const reply = await Promise.race([query, timeout]);
      if (reply === expired) return null;
      if (reply) return reply;
      const delay = Math.min(intervalMs, deadline - performance.now());
      if (delay > 0) await new Promise((resolve) => setTimeout(resolve, delay));
    }
    return null;
  } finally {
    clearTimeout(timer);
  }
}

export async function cleanup(repo: MuseRepository, now: Date, batchSize = 500): Promise<void> {
  const cutoff = new Date(now.getTime() - 30 * 86_400_000).toISOString();
  const rateCutoff = now.getTime() - 7_200_000;
  // Loop in bounded batches (<= 500 rows/tx, well below DSQL 3000 row limit, R13)
  for (let i = 0; i < 100; i++) {
    const res = await repo.cleanupBatch(cutoff, rateCutoff, batchSize);
    const total = res.messagesDeleted + res.rateLimitsDeleted + res.threadsDeleted + res.outboxDeleted;
    if (total === 0) break;
  }
}
