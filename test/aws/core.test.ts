import { describe, expect, it, vi } from "vitest";
import { createMuseAwsApp } from "../../src/aws/app";
import { processOutboxBatch } from "../../src/aws/outbox";
import type { MuseAwsConfig, MuseRepository, OutboxRecord } from "../../src/aws/ports";
import { validateWebhookUrl } from "../../src/aws/ssrf";

const museToken = ["muse", "tok", "v1"].join("-");
const museTokenNext = ["muse", "tok", "v2"].join("-");
const sigToken = ["muse", "sig", "v1"].join("-");
const signSecret = ["muse", "wh", "secret"].join("-");

function makeMockRepo(overrides: Partial<MuseRepository> = {}): MuseRepository {
  return {
    async postMessage(input) {
      return {
        ok: true,
        replayed: false,
        outboxId: input.outbox?.id ?? null,
        message: { id: 42, thread_id: input.threadId, sender: input.sender, body: input.body, created_at: input.nowIso, acked_at: null },
      };
    },
    async listMessages(input) {
      return { thread: null, messages: [], nextCursorId: input.sinceId, snapshotMaxId: input.sinceId };
    },
    async ackMessages(_t, upToId) {
      return { acked: 1, effectiveUpToId: upToId, truncated: false };
    },
    async getLatestMessage() { return null; },
    async listThreads() { return []; },
    async claimDueOutbox() { return []; },
    async claimOutboxById() { return null; },
    async markOutboxDelivered() { return true; },
    async markOutboxRetry() { return true; },
    async markOutboxDead() { return true; },
    async cleanupBounded() {
      return { deletedMessages: 0, deletedRateLimits: 0, deletedOutbox: 0, deletedIdempotencyKeys: 0, totalDeleted: 0, truncated: false };
    },
    async countPendingOutbox() { return 0; },
    ...overrides,
  };
}

describe("PR(a) AWS core ports, SSRF, outbox signing, auth, and freeze", () => {
  it("M7/D5: SSRF guard fails closed on empty allowlist, rejects creds/secret query params, and blocks DNS private IPs", async () => {
    expect(await validateWebhookUrl("https://hook.example.com/in", { allowedHostsCsv: "" })).toEqual({ ok: false, reason: "allowlist_required" });
    expect(await validateWebhookUrl("https://user:pass@hook.example.com/in", { allowedHostsCsv: "hook.example.com" })).toEqual({ ok: false, reason: "embedded_credentials_forbidden" });
    expect(await validateWebhookUrl("https://hook.example.com/in?token=abc", { allowedHostsCsv: "hook.example.com" })).toEqual({ ok: false, reason: "secret_query_param_forbidden" });
    expect(await validateWebhookUrl("https://hook.example.com/in", { allowedHostsCsv: "hook.example.com", dnsLookupFn: async () => [{ address: "169.254.169.254", family: 4 }] })).toEqual({ ok: false, reason: "dns_resolved_private_ip" });
    expect(await validateWebhookUrl("https://hook.example.com/in", { allowedHostsCsv: "hook.example.com", dnsLookupFn: async () => [{ address: "::1", family: 6 }] })).toEqual({ ok: false, reason: "dns_resolved_private_ip" });
    const ok = await validateWebhookUrl("https://hook.example.com/in", { allowedHostsCsv: "hook.example.com", dnsLookupFn: async () => [{ address: "93.184.216.34", family: 4 }] });
    expect(ok.ok).toBe(true);
  });

  it("M2: outbox signs with delivery-time timestamp (not created_at) while keeping event_id fixed across retries", async () => {
    const rec: OutboxRecord = {
      id: "out_1", event_id: "evt_fixed_123", destination_url: "https://hook.example.com/in",
      payload_json: JSON.stringify({ event: "message.created" }), status: "in_flight", attempts: 1,
      next_attempt_at: "2026-12-29T00:00:00.000Z", lease_owner: "w1", lease_until: "2026-12-29T00:10:00.000Z",
      last_error: null, created_at: "2026-12-29T00:00:00.000Z", updated_at: "2026-12-29T00:00:00.000Z", expires_at: "2026-12-30T00:00:00.000Z",
    };
    const capturedHeaders: Record<string, string>[] = [];
    const fetchMock = vi.fn<typeof fetch>().mockImplementation(async (_u, init) => {
      capturedHeaders.push((init?.headers ?? {}) as Record<string, string>);
      return new Response("ok", { status: 200 });
    });
    const deliveryTime = new Date("2026-12-29T00:10:00.000Z");
    const repo = makeMockRepo({ async claimDueOutbox() { return [rec]; } });
    const config: MuseAwsConfig = { PUBLIC_ORIGIN: "https://stg.example.com", WEBHOOK_ALLOWED_HOSTS: "hook.example.com", WEBHOOK_SIGNING_SECRET: signSecret };
    const res = await processOutboxBatch(repo, config, fetchMock, () => deliveryTime, { leaseOwner: "w1", dnsLookupFn: async () => [{ address: "93.184.216.34", family: 4 }] });
    expect(res.delivered).toBe(1);
    const hdrs = capturedHeaders[0]!;
    expect(hdrs["X-Muse-Event-Id"]).toBe("evt_fixed_123");
    const expectedTs = String(Math.floor(deliveryTime.getTime() / 1000));
    const createdTs = String(Math.floor(Date.parse(rec.created_at) / 1000));
    expect(hdrs["X-Muse-Timestamp"]).toBe(expectedTs);
    expect(hdrs["X-Muse-Timestamp"]).not.toBe(createdTs);
    expect(hdrs["X-Muse-Signature"]).toMatch(new RegExp("^t=" + expectedTs + ",v1=[0-9a-f]{64}$"));
  });

  it("M8: /v1/signal fails closed by default (token mode) and allows open only when explicitly configured", async () => {
    const repo = makeMockRepo();
    const baseCfg: MuseAwsConfig = { PUBLIC_ORIGIN: "https://stg.example.com", MUSE_API_TOKEN: museToken, MUSE_API_TOKEN_NEXT: museTokenNext, MUSE_SIGNAL_TOKEN: sigToken };
    const appDefault = createMuseAwsApp({ repo, config: baseCfg, outboxNotifier: { async enqueue() {} } });
    expect((await appDefault(new Request("https://stg.example.com/v1/signal?thread_id=t1"))).status).toBe(401);
    expect((await appDefault(new Request("https://stg.example.com/v1/signal?thread_id=t1", { headers: { Authorization: "Bearer " + sigToken } }))).status).toBe(200);
    const appOpen = createMuseAwsApp({ repo, config: { ...baseCfg, MUSE_SIGNAL_AUTH_MODE: "open" }, outboxNotifier: { async enqueue() {} } });
    expect((await appOpen(new Request("https://stg.example.com/v1/signal?thread_id=t1"))).status).toBe(200);
  });

  it("R4/M3/R5/R15/R18/R19: /v1/ask caps 20s from requestStartMs + returns request_id on 202, MCP forwards idempotency_key, 409 conflict, and freeze skips outbox", async () => {
    let seenKey: string | null | undefined;
    const repo = makeMockRepo({
      async postMessage(input) {
        seenKey = input.idempotencyKey;
        if (input.idempotencyKey === "conflict-key") return { ok: false, reason: "idempotency_conflict" };
        return { ok: true, replayed: false, outboxId: null, message: { id: 99, thread_id: input.threadId, sender: input.sender, body: input.body, created_at: input.nowIso, acked_at: null } };
      },
    });
    let nowMs = Date.parse("2026-12-29T00:00:05.000Z");
    const startMs = Date.parse("2026-12-29T00:00:00.000Z");
    const app = createMuseAwsApp({
      repo, config: { PUBLIC_ORIGIN: "https://stg.example.com", MUSE_API_TOKEN: museToken, MUSE_API_TOKEN_NEXT: museTokenNext },
      outboxNotifier: { async enqueue() {} }, requestStartMs: startMs, now: () => new Date(nowMs), sleep: async (ms) => { nowMs += ms; },
    });
    const askRes = await app(new Request("https://stg.example.com/v1/ask", {
      method: "POST", headers: { Authorization: "Bearer " + museTokenNext, "Content-Type": "application/json", "Idempotency-Key": "ask-key-1" },
      body: JSON.stringify({ thread_id: "t1", body: "hello", timeout_sec: 999 }),
    }));
    expect(askRes.status).toBe(202);
    expect(((await askRes.json()) as { request_id: string }).request_id).toBe("ask-key-1");
    expect(nowMs - startMs).toBeLessThanOrEqual(20_000);

    const conflictRes = await app(new Request("https://stg.example.com/v1/messages", {
      method: "POST", headers: { Authorization: "Bearer " + museToken, "Content-Type": "application/json", "Idempotency-Key": "conflict-key" },
      body: JSON.stringify({ thread_id: "t1", body: "different" }),
    }));
    expect(conflictRes.status).toBe(409);

    const mcpRes = await app(new Request("https://stg.example.com/mcp", {
      method: "POST", headers: { Authorization: "Bearer " + museToken, "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "post_message", arguments: { thread_id: "t1", body: "hi", idempotency_key: "mcp-key-7" } } }),
    }));
    expect(mcpRes.status).toBe(200);
    expect(seenKey).toBe("mcp-key-7");

    const frozenCfg: MuseAwsConfig = { PUBLIC_ORIGIN: "https://stg.example.com", MUSE_API_TOKEN: museToken, WRITE_MODE: "readonly" };
    const frozenApp = createMuseAwsApp({ repo, config: frozenCfg, outboxNotifier: { async enqueue() {} } });
    expect(await (await frozenApp(new Request("https://stg.example.com/health"))).json()).toEqual({ ok: true, write_mode: "readonly" });
    expect((await frozenApp(new Request("https://stg.example.com/v1/messages", { method: "POST", headers: { Authorization: "Bearer " + museToken, "Content-Type": "application/json" }, body: JSON.stringify({ thread_id: "t1", body: "no" }) }))).status).toBe(503);
    const outboxRes = await processOutboxBatch(repo, frozenCfg);
    expect(outboxRes.skippedFrozen).toBe(true);
  });
});
