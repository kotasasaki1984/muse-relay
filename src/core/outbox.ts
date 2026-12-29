import type { MuseConfig, MuseRepository, OutboxRecord } from "./ports";
import { fetchWithTimeout, isPublicHttpsUrl } from "./ssrf";

export interface OutboxProcessResult {
  processed: number;
  delivered: number;
  retried: number;
  dead: number;
}

export function computeBackoffMs(attempt: number, random: () => number = Math.random): number {
  const base = Math.min(60_000, 1_000 * Math.pow(2, Math.max(0, attempt - 1)));
  const jitter = Math.floor(random() * Math.min(1_000, Math.max(100, base * 0.25)));
  return base + jitter;
}

export function parseRetryAfterMs(header: string | null, nowMs: number): number | null {
  if (!header) return null;
  const trimmed = header.trim();
  if (/^\d+$/.test(trimmed)) {
    return Math.min(300_000, Math.max(0, Number(trimmed) * 1_000));
  }
  const dateMs = Date.parse(trimmed);
  if (Number.isFinite(dateMs)) {
    return Math.min(300_000, Math.max(0, dateMs - nowMs));
  }
  return null;
}

async function signPayload(secret: string, timestamp: number, rawBody: string): Promise<string> {
  const encoder = new TextEncoder();
  const key = await crypto.subtle.importKey(
    "raw",
    encoder.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const signature = new Uint8Array(
    await crypto.subtle.sign("HMAC", key, encoder.encode(String(timestamp) + "." + rawBody)),
  );
  const hex = Array.from(signature, (byte) => byte.toString(16).padStart(2, "0")).join("");
  return "t=" + String(timestamp) + ",v1=" + hex;
}

export async function deliverOutboxRecord(
  repo: MuseRepository,
  config: MuseConfig,
  record: OutboxRecord,
  fetchImpl: typeof fetch,
  now: () => Date,
  options: { timeoutMs?: number; random?: () => number } = {},
): Promise<"delivered" | "retried" | "dead" | "skipped"> {
  if (record.status !== "pending") return "skipped";
  const currentNow = now();
  const nowIso = currentNow.toISOString();
  const nowMs = currentNow.getTime();

  if (Date.parse(record.expires_at) <= nowMs) {
    await repo.markOutboxDead(record.id, record.attempts, null, "expired", nowIso);
    return "dead";
  }

  if (!isPublicHttpsUrl(record.destination_url, config.ALLOWED_WEBHOOK_HOSTS)) {
    console.warn(JSON.stringify({ event: "webhook_failed", reason: "ssrf_blocked" }));
    await repo.markOutboxDead(record.id, record.attempts + 1, null, "ssrf_blocked", nowIso);
    return "dead";
  }

  if (!config.GROK_WEBHOOK_SECRET) {
    console.warn(JSON.stringify({ event: "webhook_failed", error: "missing_secret" }));
    await repo.markOutboxDead(record.id, record.attempts + 1, null, "missing_secret", nowIso);
    return "dead";
  }

  const nextAttemptCount = record.attempts + 1;
  try {
    const parsed = JSON.parse(record.payload_json) as { created_at?: string };
    const timestamp = Math.floor(Date.parse(parsed.created_at ?? nowIso) / 1000);
    const sigHeader = await signPayload(config.GROK_WEBHOOK_SECRET, timestamp, record.payload_json);

    const headers = new Headers();
    const auth = config.GROK_WEBHOOK_AUTH_HEADER;
    if (auth) {
      const colon = auth.indexOf(":");
      if (colon === -1) headers.set("Authorization", auth.trim());
      else headers.set(auth.slice(0, colon).trim(), auth.slice(colon + 1).trim());
    }
    headers.set("Content-Type", "application/json");
    headers.set("X-Webhook-Signature", sigHeader);
    headers.set("X-Idempotency-Key", record.idempotency_key);

    const response = await fetchWithTimeout(
      fetchImpl,
      record.destination_url,
      { method: "POST", body: record.payload_json, headers },
      options.timeoutMs ?? 5_000,
    );

    const redirected = response.status >= 300 && response.status < 400;
    if (!redirected && response.ok) {
      await repo.markOutboxDelivered(record.id, response.status, nowIso);
      return "delivered";
    }

    const reason = redirected ? "redirect" : "http_error";
    console.warn(JSON.stringify(
      redirected
        ? { event: "webhook_failed", status: response.status, reason: "redirect" }
        : { event: "webhook_failed", status: response.status },
    ));

    const transient = !redirected && (response.status === 408 || response.status === 429 || response.status >= 500);
    if (!transient || nextAttemptCount >= record.max_attempts) {
      await repo.markOutboxDead(record.id, nextAttemptCount, response.status, reason, nowIso);
      return "dead";
    }

    const retryAfterMs = parseRetryAfterMs(response.headers.get("Retry-After"), nowMs);
    const delayMs = retryAfterMs ?? computeBackoffMs(nextAttemptCount, options.random);
    const nextAttemptAt = new Date(nowMs + delayMs).toISOString();
    await repo.markOutboxRetry(record.id, nextAttemptCount, nextAttemptAt, response.status, reason, nowIso);
    return "retried";
  } catch (error) {
    const errName = error instanceof Error ? error.name : "unknown";
    console.warn(JSON.stringify({ event: "webhook_failed", error: errName }));
    if (nextAttemptCount >= record.max_attempts) {
      await repo.markOutboxDead(record.id, nextAttemptCount, null, errName, nowIso);
      return "dead";
    }
    const delayMs = computeBackoffMs(nextAttemptCount, options.random);
    const nextAttemptAt = new Date(nowMs + delayMs).toISOString();
    await repo.markOutboxRetry(record.id, nextAttemptCount, nextAttemptAt, null, errName, nowIso);
    return "retried";
  }
}

export async function processOutboxBatch(
  repo: MuseRepository,
  config: MuseConfig,
  fetchImpl: typeof fetch,
  now: () => Date,
  options: { limit?: number; onlyId?: string; timeoutMs?: number; random?: () => number } = {},
): Promise<OutboxProcessResult> {
  const records = await repo.claimPendingOutbox(options.limit ?? 20, now().toISOString(), options.onlyId);
  const summary: OutboxProcessResult = { processed: 0, delivered: 0, retried: 0, dead: 0 };
  for (const record of records) {
    const outcome = await deliverOutboxRecord(repo, config, record, fetchImpl, now, options);
    if (outcome === "skipped") continue;
    summary.processed += 1;
    if (outcome === "delivered") summary.delivered += 1;
    else if (outcome === "retried") summary.retried += 1;
    else summary.dead += 1;
  }
  return summary;
}
