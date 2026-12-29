import type {
  DeadLetterNotifier,
  MuseAwsConfig,
  MuseRepository,
  OutboxRecord,
} from "./ports";
import {
  type DnsLookupFn,
  fetchWithTimeoutNoRedirect,
  validateWebhookUrl,
} from "./ssrf";

export const MAX_OUTBOX_ATTEMPTS = 8;
export const OUTBOX_TIMEOUT_MS = 5000;
export const DEFAULT_LEASE_SECONDS = 30;

export interface OutboxProcessOptions {
  limit?: number;
  onlyId?: string;
  leaseOwner?: string;
  leaseSeconds?: number;
  random?: () => number;
  dnsLookupFn?: DnsLookupFn;
  deadLetterNotifier?: DeadLetterNotifier;
}

export interface OutboxProcessSummary {
  processed: number;
  delivered: number;
  retried: number;
  dead: number;
  skippedFrozen: boolean;
}

async function hmacSha256Hex(secret: string, message: string): Promise<string> {
  const key = await crypto.subtle.importKey(
    "raw",
    new TextEncoder().encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const sig = await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(message));
  return Array.from(new Uint8Array(sig))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

export function parseRetryAfterMs(headerValue: string | null, nowMs: number): number | null {
  if (!headerValue) return null;
  const trimmed = headerValue.trim();
  if (/^\d+$/.test(trimmed)) return Math.min(Number(trimmed) * 1000, 300_000);
  const parsedDate = Date.parse(trimmed);
  if (!Number.isNaN(parsedDate)) {
    return Math.min(Math.max(0, parsedDate - nowMs), 300_000);
  }
  return null;
}

export function computeBackoffMs(attempts: number, retryAfterMs: number | null, random = Math.random): number {
  if (retryAfterMs !== null && retryAfterMs > 0) return retryAfterMs;
  const base = Math.min(1000 * 2 ** Math.max(0, attempts - 1), 60_000);
  const jitter = Math.floor(random() * Math.min(1000, Math.max(100, base * 0.25)));
  return base + jitter;
}

export async function deliverClaimedOutboxRecord(
  record: OutboxRecord,
  repo: MuseRepository,
  config: MuseAwsConfig,
  leaseOwner: string,
  fetchImpl: typeof fetch,
  now: () => Date,
  options: Pick<OutboxProcessOptions, "random" | "dnsLookupFn" | "deadLetterNotifier"> = {},
): Promise<"delivered" | "retried" | "dead" | "lease_lost"> {
  const nowDate = now();
  const nowMs = nowDate.getTime();
  const nowIso = nowDate.toISOString();

  if (Date.parse(record.expires_at) <= nowMs) {
    const updated = await repo.markOutboxDead(record.id, leaseOwner, record.attempts, "expired", nowIso);
    if (!updated) return "lease_lost";
    await options.deadLetterNotifier?.sendDead(record, "expired");
    return "dead";
  }

  const ssrf = await validateWebhookUrl(record.destination_url, {
    allowedHostsCsv: config.WEBHOOK_ALLOWED_HOSTS,
    requireAllowlist: true,
    dnsLookupFn: options.dnsLookupFn,
  });
  if (!ssrf.ok) {
    const reason = `ssrf_blocked:${ssrf.reason}`;
    const updated = await repo.markOutboxDead(record.id, leaseOwner, record.attempts + 1, reason, nowIso);
    if (!updated) return "lease_lost";
    await options.deadLetterNotifier?.sendDead(record, reason);
    return "dead";
  }

  // M2 fix: event_id stays fixed across retries for receiver dedup, while signature timestamp uses delivery time!
  const deliveryTs = String(Math.floor(nowMs / 1000));
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    "X-Muse-Event-Id": record.event_id,
    "X-Muse-Timestamp": deliveryTs,
  };
  if (config.WEBHOOK_SIGNING_SECRET) {
    const sig = await hmacSha256Hex(config.WEBHOOK_SIGNING_SECRET, `${deliveryTs}.${record.payload_json}`);
    headers["X-Muse-Signature"] = `t=${deliveryTs},v1=${sig}`;
  }

  const nextAttemptCount = record.attempts + 1;
  let retryAfterMs: number | null = null;
  let errorCode = "network_error";
  let permanent = false;

  try {
    const resp = await fetchWithTimeoutNoRedirect(
      record.destination_url,
      { method: "POST", headers, body: record.payload_json },
      OUTBOX_TIMEOUT_MS,
      fetchImpl,
    );
    if (resp.status >= 200 && resp.status < 300) {
      const ok = await repo.markOutboxDelivered(record.id, leaseOwner, now().toISOString());
      return ok ? "delivered" : "lease_lost";
    }
    if (resp.status >= 300 && resp.status < 400) {
      errorCode = `redirect_${resp.status}`;
      permanent = true;
    } else if (resp.status === 429) {
      errorCode = "http_429";
      retryAfterMs = parseRetryAfterMs(resp.headers.get("Retry-After"), now().getTime());
    } else if (resp.status >= 400 && resp.status < 500 && resp.status !== 408) {
      errorCode = `http_${resp.status}`;
      permanent = true;
    } else {
      errorCode = `http_${resp.status}`;
    }
  } catch (err) {
    errorCode = err instanceof Error ? err.name : "fetch_error";
  }

  const finishIso = now().toISOString();
  if (permanent || nextAttemptCount >= MAX_OUTBOX_ATTEMPTS) {
    const updated = await repo.markOutboxDead(record.id, leaseOwner, nextAttemptCount, errorCode, finishIso);
    if (!updated) return "lease_lost";
    await options.deadLetterNotifier?.sendDead(record, errorCode);
    return "dead";
  }

  const delayMs = computeBackoffMs(nextAttemptCount, retryAfterMs, options.random);
  const nextAttemptIso = new Date(now().getTime() + delayMs).toISOString();
  const updated = await repo.markOutboxRetry(
    record.id,
    leaseOwner,
    nextAttemptCount,
    nextAttemptIso,
    errorCode,
    finishIso,
  );
  return updated ? "retried" : "lease_lost";
}

export async function processOutboxBatch(
  repo: MuseRepository,
  config: MuseAwsConfig,
  fetchImpl: typeof fetch = fetch,
  now: () => Date = () => new Date(),
  options: OutboxProcessOptions = {},
): Promise<OutboxProcessSummary> {
  // R18/R19 freeze fix: NEVER mutate outbox during WRITE_MODE=readonly
  if (config.WRITE_MODE === "readonly") {
    return { processed: 0, delivered: 0, retried: 0, dead: 0, skippedFrozen: true };
  }

  const leaseOwner = options.leaseOwner ?? `worker_${crypto.randomUUID()}`;
  const leaseSeconds = options.leaseSeconds ?? DEFAULT_LEASE_SECONDS;
  const nowIso = now().toISOString();

  const records = options.onlyId
    ? (() => repo.claimOutboxById(options.onlyId!, nowIso, leaseOwner, leaseSeconds).then((r) => (r ? [r] : [])))()
    : repo.claimDueOutbox(options.limit ?? 5, nowIso, leaseOwner, leaseSeconds);

  const claimed = await records;
  const summary: OutboxProcessSummary = {
    processed: 0,
    delivered: 0,
    retried: 0,
    dead: 0,
    skippedFrozen: false,
  };

  for (const rec of claimed) {
    summary.processed += 1;
    const outcome = await deliverClaimedOutboxRecord(rec, repo, config, leaseOwner, fetchImpl, now, options);
    if (outcome === "delivered") summary.delivered += 1;
    else if (outcome === "retried") summary.retried += 1;
    else if (outcome === "dead") summary.dead += 1;
  }
  return summary;
}
