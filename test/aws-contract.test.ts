import { describe, expect, it, vi } from "vitest";
import { createCleanupLambdaHandler } from "../src/adapters/aws/cleanup-lambda";
import { createDeliveryLambdaHandler } from "../src/adapters/aws/delivery-lambda";
import { validateDsqlConnectionConfig, withOccRetry } from "../src/adapters/aws/dsql-client";
import { type ApiGatewayHttpEventV2, eventV2ToRequest, responseToEventV2Result } from "../src/adapters/aws/http-api-v2";
import { createLambdaHandler } from "../src/adapters/aws/lambda";
import { PgMuseRepository } from "../src/adapters/aws/pg-repository";
import { SsmSecretProvider } from "../src/adapters/aws/ssm-secrets";
import { D1MuseRepository } from "../src/adapters/cloudflare/d1-repository";
import { createCoreApp } from "../src/core/app";
import { computeBackoffMs, parseRetryAfterMs, processOutboxBatch } from "../src/core/outbox";
import type { MuseConfig, MuseRepository } from "../src/core/ports";
import { isPublicHttpsUrl } from "../src/core/ssrf";
import { createPgliteClient } from "./helpers/pglite-pg";
import { createSqliteD1 } from "./helpers/sqlite-d1";

const grokKey = ["grok", "test", "v1"].join("-");
const grokKeyNext = ["grok", "test", "v2"].join("-");
const museKey = ["muse", "test", "v1"].join("-");
const signalToken = ["signal", "test", "v1"].join("-");
const webhookUrl = "https://grok-receiver.example.com/hook";
const webhookSecret = ["hook", "test", "v1"].join("-");
const publicOrigin = "https://api-stg.example.com";

function baseConfig(overrides: Partial<MuseConfig> = {}): MuseConfig {
  return {
    GROK_RELAY_KEY: grokKey,
    MUSE_CONNECTOR_KEY: museKey,
    PUBLIC_ORIGIN: publicOrigin,
    ...overrides,
  };
}

function makeEvent(method: string, path: string, options: {
  query?: string;
  headers?: Record<string, string>;
  cookies?: string[];
  body?: string;
  isBase64Encoded?: boolean;
} = {}): ApiGatewayHttpEventV2 {
  return {
    rawPath: path,
    rawQueryString: options.query ?? "",
    headers: options.headers ?? {},
    cookies: options.cookies,
    body: options.body,
    isBase64Encoded: options.isBase64Encoded,
    requestContext: { http: { method, path } },
  };
}

// R1 & R3: Identical contract suite runs against BOTH D1 (SQLite) AND PGlite (PostgreSQL 16)
describe.each(["d1", "pglite"] as const)("dual-backend contract suite (%s)", (backend) => {
  async function createRepo(): Promise<{ repo: MuseRepository; close?: () => Promise<void> }> {
    if (backend === "d1") {
      return { repo: new D1MuseRepository(createSqliteD1().db) };
    }
    const { client, pg } = await createPgliteClient();
    return { repo: new PgMuseRepository(client), close: () => pg.close() };
  }

  it("R1/R12: posts, lists with snapshot_max_id, acks, and never skips messages across since + up_to_id", async () => {
    const { repo, close } = await createRepo();
    try {
      const app = createCoreApp({ now: () => new Date("2026-12-29T00:00:00.000Z") });
      const config = baseConfig();

      // Insert 3 messages from grok
      for (const text of ["msg-1", "msg-2", "msg-3"]) {
        const res = await app.handleRequest(
          new Request(`${publicOrigin}/v1/messages`, {
            method: "POST",
            headers: { Authorization: `Bearer ${grokKey}`, "Content-Type": "application/json" },
            body: JSON.stringify({ text, thread_id: "t-order" }),
          }),
          { repo, config },
        );
        expect(res.status).toBe(201);
      }

      // Page 1: limit=2
      const p1 = await app.handleRequest(
        new Request(`${publicOrigin}/v1/messages?since=0&limit=2`, {
          headers: { Authorization: `Bearer ${museKey}` },
        }),
        { repo, config },
      );
      expect(p1.status).toBe(200);
      expect(Number(p1.headers.get("X-Snapshot-Max-Id"))).toBe(3);
      const body1 = await p1.json() as { messages: Array<{ id: number; text: string }> };
      expect(body1.messages.map((m) => m.id)).toEqual([1, 2]);

      // Concurrent insert of msg-4 while muse acks up_to_id=2
      await app.handleRequest(
        new Request(`${publicOrigin}/v1/messages`, {
          method: "POST",
          headers: { Authorization: `Bearer ${grokKey}`, "Content-Type": "application/json" },
          body: JSON.stringify({ text: "msg-4", thread_id: "t-order" }),
        }),
        { repo, config },
      );
      const ackRes = await app.handleRequest(
        new Request(`${publicOrigin}/v1/messages/ack`, {
          method: "POST",
          headers: { Authorization: `Bearer ${museKey}`, "Content-Type": "application/json" },
          body: JSON.stringify({ up_to_id: 2 }),
        }),
        { repo, config },
      );
      expect(await ackRes.json()).toEqual({ ok: true, up_to_id: 2, updated: 2 });

      // Page 2 with since=2 returns [3, 4] without skipping anything
      const p2 = await app.handleRequest(
        new Request(`${publicOrigin}/v1/messages?since=2&unread_only=1`, {
          headers: { Authorization: `Bearer ${museKey}` },
        }),
        { repo, config },
      );
      const body2 = await p2.json() as { messages: Array<{ id: number; text: string }> };
      expect(body2.messages.map((m) => m.id)).toEqual([3, 4]);
    } finally {
      await close?.();
    }
  });

  it("R4: Idempotency-Key deduplicates retried POST /v1/messages without duplicating hop or message", async () => {
    const { repo, close } = await createRepo();
    try {
      const app = createCoreApp({ now: () => new Date("2026-12-29T00:00:00.000Z") });
      const config = baseConfig();
      const makeReq = () =>
        new Request(`${publicOrigin}/v1/messages`, {
          method: "POST",
          headers: {
            Authorization: `Bearer ${museKey}`,
            "Content-Type": "application/json",
            "Idempotency-Key": "req-retry-001",
          },
          body: JSON.stringify({ text: "hello once", thread_id: "t-idemp" }),
        });

      const r1 = await app.handleRequest(makeReq(), { repo, config });
      const r2 = await app.handleRequest(makeReq(), { repo, config });
      expect(r1.status).toBe(201);
      expect(r2.status).toBe(201);
      expect(await r1.json()).toEqual(await r2.json());

      const list = await repo.listMessages({ sender: "grok", since: 0, unread_only: false, limit: 20 });
      expect(list.messages).toHaveLength(1);
    } finally {
      await close?.();
    }
  });

  it("R6: transactional outbox persists webhook row atomically and redelivers with backoff + Retry-After", async () => {
    const { repo, close } = await createRepo();
    try {
      let currentMs = Date.parse("2026-12-29T00:00:00.000Z");
      const now = () => new Date(currentMs);
      const enqueued: string[] = [];
      const app = createCoreApp({ now });
      const config = baseConfig({ GROK_WEBHOOK_URL: webhookUrl, GROK_WEBHOOK_SECRET: webhookSecret });

      // Simulate SQS enqueue failure after DB commit -> outbox row MUST still exist in DB!
      const res = await app.handleRequest(
        new Request(`${publicOrigin}/v1/messages`, {
          method: "POST",
          headers: { Authorization: `Bearer ${museKey}`, "Content-Type": "application/json" },
          body: JSON.stringify({ text: "trigger outbox", thread_id: "t-outbox" }),
        }),
        {
          repo,
          config,
          outboxNotifier: {
            async enqueue(id) {
              enqueued.push(id);
              throw new Error("sqs_unavailable");
            },
          },
        },
      );
      expect(res.status).toBe(201);
      expect(enqueued).toHaveLength(1);
      expect(await repo.countPendingOutbox()).toBe(1);

      // Attempt 1: 429 with Retry-After: 5 -> stays pending, next_attempt_at >= +5s
      const fetchMock = vi
        .fn<typeof fetch>()
        .mockResolvedValueOnce(new Response("rate limited", { status: 429, headers: { "Retry-After": "5" } }))
        .mockResolvedValueOnce(new Response("ok", { status: 200 }));

      const pass1 = await processOutboxBatch(repo, config, fetchMock, now, { random: () => 0 });
      expect(pass1).toEqual({ processed: 1, delivered: 0, retried: 1, dead: 0 });
      expect(await repo.countPendingOutbox()).toBe(1);

      // Before Retry-After window expires -> 0 claimed
      currentMs += 3_000;
      const passTooEarly = await processOutboxBatch(repo, config, fetchMock, now);
      expect(passTooEarly.processed).toBe(0);

      // After Retry-After -> succeeds and marks delivered
      currentMs += 3_000;
      const pass2 = await processOutboxBatch(repo, config, fetchMock, now);
      expect(pass2).toEqual({ processed: 1, delivered: 1, retried: 0, dead: 0 });
      expect(await repo.countPendingOutbox()).toBe(0);

      // Redelivering same outbox ID is idempotent (skipped)
      const pass3 = await processOutboxBatch(repo, config, fetchMock, now, { onlyId: enqueued[0] });
      expect(pass3.processed).toBe(0);
      expect(fetchMock).toHaveBeenCalledTimes(2);
    } finally {
      await close?.();
    }
  });

  it("R18/R19: WRITE_MODE=readonly rejects writes with 503 write_frozen while allowing reads and outbox drain", async () => {
    const { repo, close } = await createRepo();
    try {
      const app = createCoreApp({ now: () => new Date("2026-12-29T00:00:00.000Z") });
      const roConfig = baseConfig({ WRITE_MODE: "readonly" });

      const postRes = await app.handleRequest(
        new Request(`${publicOrigin}/v1/messages`, {
          method: "POST",
          headers: { Authorization: `Bearer ${grokKey}`, "Content-Type": "application/json" },
          body: JSON.stringify({ text: "blocked during freeze" }),
        }),
        { repo, config: roConfig },
      );
      expect(postRes.status).toBe(503);
      expect(await postRes.json()).toEqual({ error: "write_frozen" });

      const ackRes = await app.handleRequest(
        new Request(`${publicOrigin}/v1/messages/ack`, {
          method: "POST",
          headers: { Authorization: `Bearer ${grokKey}`, "Content-Type": "application/json" },
          body: JSON.stringify({ up_to_id: 1 }),
        }),
        { repo, config: roConfig },
      );
      expect(ackRes.status).toBe(503);

      // Reads & health stay available
      const health = await app.handleRequest(new Request(`${publicOrigin}/health`), { repo, config: roConfig });
      expect(health.status).toBe(200);
      const list = await app.handleRequest(
        new Request(`${publicOrigin}/v1/messages`, { headers: { Authorization: `Bearer ${museKey}` } }),
        { repo, config: roConfig },
      );
      expect(list.status).toBe(200);
    } finally {
      await close?.();
    }
  });
});

describe("AWS Lambda adapter, HTTP API v2, SSM, DSQL, SSRF, R4/R5/R6/R8/R13/R14/R15", () => {
  it("R2: HTTP API v2 preserves rawPath, query, base64 raw bytes, cookies, Set-Cookie, fixed PUBLIC_ORIGIN, and 256KB limit", async () => {
    const rawUtf8 = JSON.stringify({ text: "こんにちは AWS" });
    const b64 = Buffer.from(rawUtf8, "utf8").toString("base64");
    const ev = makeEvent("POST", "/v1/messages", {
      query: "foo=1&bar=2",
      headers: { host: "evil.example.net", "x-forwarded-host": "spoof.example.net", "content-type": "application/json" },
      cookies: ["a=1", "b=2"],
      body: b64,
      isBase64Encoded: true,
    });
    const { request, rawBodyBytes } = eventV2ToRequest(ev, publicOrigin);
    expect(request.url).toBe(`${publicOrigin}/v1/messages?foo=1&bar=2`);
    expect(request.headers.get("cookie")).toBe("a=1; b=2");
    expect(Buffer.from(rawBodyBytes).toString("utf8")).toBe(rawUtf8);

    // 204 empty body + Set-Cookie preservation
    const resp204 = new Response(null, { status: 204, headers: { "Set-Cookie": "sid=abc; HttpOnly" } });
    const out204 = await responseToEventV2Result(resp204);
    expect(out204.statusCode).toBe(204);
    expect(out204.body).toBeUndefined();
    expect(out204.cookies).toEqual(["sid=abc; HttpOnly"]);

    // Oversized > 256KB response rejected
    const huge = new Response("x".repeat(256 * 1024 + 10), { status: 200, headers: { "content-type": "text/plain" } });
    const outHuge = await responseToEventV2Result(huge);
    expect(outHuge.statusCode).toBe(500);
    expect(JSON.parse(outHuge.body!)).toEqual({ error: "response_too_large" });
  });

  it("R2/R4/R5/R6/R8/R15: Lambda handler enforces 256KB input, fixed origin, GET /mcp 405, /v1/signal token, key rotation, and SQS delivery", async () => {
    const { client, pg } = await createPgliteClient();
    try {
      const repo = new PgMuseRepository(client);
      const enqueued: string[] = [];
      let ssmCalls = 0;
      let clockMs = 1_000_000;
      const secretProvider = new SsmSecretProvider({
        parameterMap: {
          GROK_RELAY_KEY: "/relay/muse-relay/stg/GROK_RELAY_KEY",
          GROK_RELAY_KEY_NEXT: "/relay/muse-relay/stg/GROK_RELAY_KEY_NEXT",
          MUSE_CONNECTOR_KEY: "/relay/muse-relay/stg/MUSE_CONNECTOR_KEY",
          MUSE_SIGNAL_TOKEN: "/relay/muse-relay/stg/MUSE_SIGNAL_TOKEN",
          GROK_WEBHOOK_URL: "/relay/muse-relay/stg/GROK_WEBHOOK_URL",
          GROK_WEBHOOK_SECRET: "/relay/muse-relay/stg/GROK_WEBHOOK_SECRET",
        },
        requiredKeys: ["GROK_RELAY_KEY", "MUSE_CONNECTOR_KEY"],
        ttlMs: 60_000,
        now: () => clockMs,
        fetcher: {
          async getParameters(names) {
            ssmCalls += 1;
            expect(names).not.toContain("*");
            return {
              "/relay/muse-relay/stg/GROK_RELAY_KEY": grokKey,
              "/relay/muse-relay/stg/GROK_RELAY_KEY_NEXT": grokKeyNext,
              "/relay/muse-relay/stg/MUSE_CONNECTOR_KEY": museKey,
              "/relay/muse-relay/stg/MUSE_SIGNAL_TOKEN": signalToken,
              "/relay/muse-relay/stg/GROK_WEBHOOK_URL": webhookUrl,
              "/relay/muse-relay/stg/GROK_WEBHOOK_SECRET": webhookSecret,
            };
          },
        },
      });

      const handler = createLambdaHandler({
        repo,
        secretProvider,
        publicOrigin,
        outboxNotifier: { async enqueue(id) { enqueued.push(id); } },
        staticConfig: { SIGNAL_MINIMAL: "true" },
        appOptions: { askTimeoutMs: 25_000, askPollIntervalMs: 5 },
      });

      // R2: fixed PUBLIC_ORIGIN in /openapi.json even if Host header is spoofed
      const specRes = await handler(makeEvent("GET", "/openapi.json", { headers: { host: "evil.example.net" } }));
      expect(specRes.statusCode).toBe(200);
      expect(JSON.parse(specRes.body!).servers).toEqual([{ url: publicOrigin }]);

      // R2: > 256KB request returns 413
      const bigRes = await handler(makeEvent("POST", "/v1/messages", {
        headers: { authorization: `Bearer ${grokKey}`, "content-type": "application/json" },
        body: "a".repeat(256 * 1024 + 1),
      }));
      expect(bigRes.statusCode).toBe(413);

      // R5: GET /mcp returns 405 Allow: POST
      const getMcp = await handler(makeEvent("GET", "/mcp", { headers: { authorization: `Bearer ${grokKey}` } }));
      expect(getMcp.statusCode).toBe(405);
      expect(getMcp.headers?.allow).toBe("POST");

      // R8: /v1/signal requires MUSE_SIGNAL_TOKEN when configured, returns minimal body
      const sigNoAuth = await handler(makeEvent("GET", "/v1/signal"));
      expect(sigNoAuth.statusCode).toBe(401);
      const sigOk = await handler(makeEvent("GET", "/v1/signal", { headers: { authorization: `Bearer ${signalToken}` } }));
      expect(sigOk.statusCode).toBe(200);
      expect(JSON.parse(sigOk.body!)).toEqual({ has_unread: false });

      // R15: Secondary rotation key GROK_RELAY_KEY_NEXT works; SSM cached across calls
      const rotRes = await handler(makeEvent("POST", "/v1/messages", {
        headers: { authorization: `Bearer ${grokKeyNext}`, "content-type": "application/json" },
        body: JSON.stringify({ text: "rotated key works" }),
      }));
      expect(rotRes.statusCode).toBe(201);
      expect(ssmCalls).toBe(1);

      // R6: Muse post enqueues outbox ID -> SQS delivery Lambda delivers with partial batch failure support
      const musePost = await handler(makeEvent("POST", "/v1/messages", {
        headers: { authorization: `Bearer ${museKey}`, "content-type": "application/json" },
        body: JSON.stringify({ text: "ping grok via sqs" }),
      }));
      expect(musePost.statusCode).toBe(201);
      expect(enqueued).toHaveLength(1);

      const sqsFetch = vi.fn<typeof fetch>()
        .mockResolvedValueOnce(new Response("err", { status: 503 }))
        .mockResolvedValueOnce(new Response("ok", { status: 200 }));
      const deliveryHandler = createDeliveryLambdaHandler({
        repo,
        secretProvider,
        fetchImpl: sqsFetch,
        now: () => new Date("2026-12-29T00:00:00.000Z"),
        random: () => 0,
      });

      const batch1 = await deliveryHandler({
        Records: [{ messageId: "sqs-1", body: JSON.stringify({ outboxId: enqueued[0] }) }],
      });
      expect(batch1.batchItemFailures).toEqual([{ itemIdentifier: "sqs-1" }]);

      const batch2 = await deliveryHandler({
        Records: [{ messageId: "sqs-1", body: JSON.stringify({ outboxId: enqueued[0] }) }],
      });
      expect(batch2.batchItemFailures).toEqual([]);

      // R13/R6: Cleanup Lambda executes bounded cleanup + outbox sweep
      const cleanupHandler = createCleanupLambdaHandler({
        repo,
        secretProvider,
        fetchImpl: sqsFetch,
        now: () => new Date("2027-03-01T00:00:00.000Z"),
        batchSize: 50,
      });
      const cleaned = await cleanupHandler();
      expect(cleaned.ok).toBe(true);
    } finally {
      await pg.close();
    }
  });

  it("R7: SSRF guard blocks localhost, private IPs, metadata IP, IPv6, and non-HTTPS", () => {
    expect(isPublicHttpsUrl("https://hooks.example.com/v1")).toBe(true);
    expect(isPublicHttpsUrl("http://hooks.example.com/v1")).toBe(false);
    expect(isPublicHttpsUrl("https://169.254.169.254/latest/meta-data")).toBe(false);
    expect(isPublicHttpsUrl("https://127.0.0.1/hook")).toBe(false);
    expect(isPublicHttpsUrl("https://10.0.0.1/hook")).toBe(false);
    expect(isPublicHttpsUrl("https://[::1]/hook")).toBe(false);
    expect(isPublicHttpsUrl("https://2130706433/hook")).toBe(false);
    expect(isPublicHttpsUrl("https://other.example.com/v1", "hooks.example.com")).toBe(false);
    expect(isPublicHttpsUrl("https://hooks.example.com/v1", "hooks.example.com")).toBe(true);
  });

  it("R6: backoff with jitter and Retry-After parsing are bounded", () => {
    expect(computeBackoffMs(1, () => 0)).toBe(1_000);
    expect(computeBackoffMs(10, () => 0)).toBe(60_000);
    expect(parseRetryAfterMs("12", 1000)).toBe(12_000);
    expect(parseRetryAfterMs("9999", 1000)).toBe(300_000);
  });

  it("R13: withOccRetry retries SQLSTATE 40001 / OC000 from BEGIN and succeeds", async () => {
    let attempts = 0;
    const result = await withOccRetry(
      async () => {
        attempts += 1;
        if (attempts < 3) {
          const err = Object.assign(new Error("OC000 conflict"), { code: "40001" });
          throw err;
        }
        return "committed";
      },
      { maxAttempts: 5, baseDelayMs: 1, random: () => 0 },
    );
    expect(result).toBe("committed");
    expect(attempts).toBe(3);
  });

  it("R14: validateDsqlConnectionConfig rejects admin user in runtime mode and non-verify-full TLS", () => {
    expect(() =>
      validateDsqlConnectionConfig({
        endpoint: "abc.dsql.ap-northeast-1.on.aws",
        dbUser: "admin",
        region: "ap-northeast-1",
        roleMode: "runtime",
      }),
    ).toThrow(/admin/);

    expect(() =>
      validateDsqlConnectionConfig({
        endpoint: "abc.dsql.ap-northeast-1.on.aws",
        dbUser: "relay_app",
        region: "ap-northeast-1",
        roleMode: "runtime",
        sslMode: "verify-full",
      }),
    ).not.toThrow();

    // Migration role is allowed to use admin
    expect(() =>
      validateDsqlConnectionConfig({
        endpoint: "abc.dsql.ap-northeast-1.on.aws",
        dbUser: "admin",
        region: "ap-northeast-1",
        roleMode: "migration",
      }),
    ).not.toThrow();
  });

  it("R15: SsmSecretProvider fails closed when required secret is missing", async () => {
    const provider = new SsmSecretProvider({
      parameterMap: { GROK_RELAY_KEY: "/relay/muse-relay/stg/GROK_RELAY_KEY" },
      requiredKeys: ["GROK_RELAY_KEY"],
      fetcher: { async getParameters() { return {}; } },
    });
    await expect(provider.load()).rejects.toThrow("missing_required_secret:GROK_RELAY_KEY");
  });
});
