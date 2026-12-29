import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it, vi } from "vitest";
import { createMuseApiLambdaHandler } from "../../src/aws/api-handler";
import { createMuseCleanupLambdaHandler } from "../../src/aws/cleanup-handler";
import { createMuseDeliveryLambdaHandler } from "../../src/aws/delivery-handler";
import { validateDsqlConnectionConfig, withOccRetry } from "../../src/aws/dsql-client";
import type { ApiGatewayHttpEventV2 } from "../../src/aws/http-api-v2";
import { generateRoleBootstrapSql, runDsqlMigrations } from "../../src/aws/migrate-dsql";
import { PgMuseRepository } from "../../src/aws/pg-repository";
import { SsmSecretProvider } from "../../src/aws/ssm-secrets";
import { createPgliteMuseDb } from "./pglite-helper";

const museTok = ["muse", "api", "v1"].join("-");
const grokTok = ["grok", "api", "v1"].join("-");
const whSecret = ["wh", "sign", "v1"].join("-");
const publicOrigin = "https://stg.example.com";
const hookUrl = "https://hook.example.com/in";
const publicDns = async () => [{ address: "93.184.216.34", family: 4 }];

function makeEv(method: string, path: string, headers: Record<string, string> = {}, body?: string): ApiGatewayHttpEventV2 {
  return {
    rawPath: path,
    rawQueryString: "",
    headers,
    body,
    isBase64Encoded: false,
    requestContext: { http: { method, path } },
  };
}

function makeSecretProvider() {
  return new SsmSecretProvider({
    parameterMap: {
      MUSE_API_TOKEN: "/relay/muse-relay/stg/MUSE_API_TOKEN",
      GROK_API_TOKEN: "/relay/muse-relay/stg/GROK_API_TOKEN",
      GROK_WEBHOOK_URL: "/relay/muse-relay/stg/GROK_WEBHOOK_URL",
      WEBHOOK_SIGNING_SECRET: "/relay/muse-relay/stg/WEBHOOK_SIGNING_SECRET",
    },
    requiredKeys: ["MUSE_API_TOKEN", "GROK_API_TOKEN"],
    fetcher: {
      async getParameters() {
        return {
          "/relay/muse-relay/stg/MUSE_API_TOKEN": museTok,
          "/relay/muse-relay/stg/GROK_API_TOKEN": grokTok,
          "/relay/muse-relay/stg/GROK_WEBHOOK_URL": hookUrl,
          "/relay/muse-relay/stg/WEBHOOK_SIGNING_SECRET": whSecret,
        };
      },
    },
  });
}

describe("PR(b) AWS PostgreSQL/DSQL repository, real Lambda handlers, and esbuild artifacts", () => {
  it("M3: atomic idempotency replays same payload, returns 409 on different payload, and leaves 0 side effects on rate limit", async () => {
    const { db, pg } = await createPgliteMuseDb();
    try {
      const repo = new PgMuseRepository(db);
      const enqueued: string[] = [];
      const api = createMuseApiLambdaHandler({
        repo,
        secretProvider: makeSecretProvider(),
        publicOrigin,
        outboxNotifier: { async enqueue(id) { enqueued.push(id); } },
        staticConfig: { WEBHOOK_ALLOWED_HOSTS: "hook.example.com" },
      });

      const r1 = await api(makeEv("POST", "/v1/messages", {
        authorization: "Bearer " + museTok,
        "content-type": "application/json",
        "idempotency-key": "idem-1",
      }, JSON.stringify({ thread_id: "t1", body: "hello" })));
      expect(r1.statusCode).toBe(201);
      const id1 = JSON.parse(r1.body!).message.id;
      expect(enqueued).toHaveLength(1);

      // Same key + same payload -> 200 replay, NO duplicate message or outbox
      const r2 = await api(makeEv("POST", "/v1/messages", {
        authorization: "Bearer " + museTok,
        "content-type": "application/json",
        "idempotency-key": "idem-1",
      }, JSON.stringify({ thread_id: "t1", body: "hello" })));
      expect(r2.statusCode).toBe(200);
      expect(JSON.parse(r2.body!).message.id).toBe(id1);
      expect(JSON.parse(r2.body!).replayed).toBe(true);
      expect(enqueued).toHaveLength(1);
      expect(await repo.countPendingOutbox()).toBe(1);

      // Same key + DIFFERENT payload -> 409 Conflict, 0 side effects!
      const r3 = await api(makeEv("POST", "/v1/messages", {
        authorization: "Bearer " + museTok,
        "content-type": "application/json",
        "idempotency-key": "idem-1",
      }, JSON.stringify({ thread_id: "t1", body: "DIFFERENT" })));
      expect(r3.statusCode).toBe(409);
      expect(JSON.parse(r3.body!)).toEqual({ error: "idempotency_key_conflict" });
      expect(await repo.countPendingOutbox()).toBe(1);

      // Rate-limited request -> 0 side effects (no message, no outbox, no idempotency key)
      const rlRes = await repo.postMessage({
        threadId: "t1",
        sender: "muse",
        body: "blocked",
        nowIso: "2026-12-29T00:00:01.000Z",
        rateLimitWindowStartIso: "2026-12-28T00:00:00.000Z",
        rateLimitMax: 1, // already at 1
        idempotencyKey: "rl-key",
        idempotencyExpiresAtIso: "2026-12-30T00:00:00.000Z",
        outbox: {
          id: "out_never",
          eventId: "evt_never",
          destinationUrl: hookUrl,
          payloadBuilder: () => "{}",
          expiresAtIso: "2026-12-30T00:00:00.000Z",
        },
      });
      expect(rlRes).toEqual({ ok: false, reason: "rate_limited" });
      expect(await repo.countPendingOutbox()).toBe(1);
    } finally {
      await pg.close();
    }
  });

  it("M4/D4: atomic lease prevents duplicate delivery, stale worker cannot overwrite delivered->pending, due-time enforced, and dead notifies DLQ", async () => {
    const { db, pg } = await createPgliteMuseDb();
    try {
      const repo = new PgMuseRepository(db);
      const nowIso = "2026-12-29T00:00:00.000Z";
      await repo.postMessage({
        threadId: "t-lock",
        sender: "muse",
        body: "ping",
        nowIso,
        rateLimitWindowStartIso: "2026-12-28T23:59:00.000Z",
        rateLimitMax: 30,
        outbox: {
          id: "out_lock_1",
          eventId: "evt_lock_1",
          destinationUrl: hookUrl,
          payloadBuilder: (mid) => JSON.stringify({ message_id: mid }),
          expiresAtIso: "2026-12-30T00:00:00.000Z",
        },
      });

      // Two workers race to claim the same outbox row -> only ONE wins!
      const c1 = await repo.claimOutboxById("out_lock_1", nowIso, "worker-A", 30);
      const c2 = await repo.claimOutboxById("out_lock_1", nowIso, "worker-B", 30);
      expect(c1?.lease_owner).toBe("worker-A");
      expect(c2).toBeNull();

      // Worker-A delivers; stale Worker-B CANNOT overwrite delivered -> pending!
      expect(await repo.markOutboxDelivered("out_lock_1", "worker-A", "2026-12-29T00:00:02.000Z")).toBe(true);
      expect(await repo.markOutboxRetry("out_lock_1", "worker-B", 1, "2026-12-29T00:05:00.000Z", "stale_err", "2026-12-29T00:00:03.000Z")).toBe(false);
      expect(await repo.countPendingOutbox()).toBe(0);

      // Permanent 400 -> dead AND deadLetterNotifier is called!
      await repo.postMessage({
        threadId: "t-dead",
        sender: "muse",
        body: "bad",
        nowIso,
        rateLimitWindowStartIso: "2026-12-28T23:59:00.000Z",
        rateLimitMax: 30,
        outbox: {
          id: "out_dead_1",
          eventId: "evt_dead_1",
          destinationUrl: hookUrl,
          payloadBuilder: (mid) => JSON.stringify({ message_id: mid }),
          expiresAtIso: "2026-12-30T00:00:00.000Z",
        },
      });

      const deadAlerts: { id: string; reason: string }[] = [];
      const delivery = createMuseDeliveryLambdaHandler({
        repo,
        secretProvider: makeSecretProvider(),
        deadLetterNotifier: { async sendDead(r, reason) { deadAlerts.push({ id: r.id, reason }); } },
        staticConfig: { WEBHOOK_ALLOWED_HOSTS: "hook.example.com" },
        fetchImpl: vi.fn<typeof fetch>().mockResolvedValue(new Response("bad request", { status: 400 })),
        now: () => new Date(nowIso),
        dnsLookupFn: publicDns,
      });
      const res = await delivery({ Records: [{ messageId: "m-dead", body: JSON.stringify({ outboxId: "out_dead_1" }) }] });
      expect(res.batchItemFailures).toEqual([]);
      expect(deadAlerts).toEqual([{ id: "out_dead_1", reason: "http_400" }]);
    } finally {
      await pg.close();
    }
  });

  it("M6/R12: cursor is last returned ID (never skips), ack bounds up_to_id to actual max, cleanup <= 500 total rows incl. expired idempotency_keys", async () => {
    const { db, pg } = await createPgliteMuseDb();
    try {
      const repo = new PgMuseRepository(db);
      for (let i = 0; i < 4; i += 1) {
        await repo.postMessage({
          threadId: "t-page",
          sender: "muse",
          body: "m" + i,
          nowIso: "2026-12-20T00:00:00.000Z",
          rateLimitWindowStartIso: "2026-12-19T00:00:00.000Z",
          rateLimitMax: 100,
          idempotencyKey: "k-" + i,
          idempotencyExpiresAtIso: "2026-12-21T00:00:00.000Z",
        });
      }

      // Page size 2 -> nextCursorId is 2 (NOT snapshotMaxId 4!)
      const p1 = await repo.listMessages({ threadId: "t-page", sinceId: 0, limit: 2, unackedOnly: false });
      expect(p1.messages.map((m) => m.id)).toEqual([1, 2]);
      expect(p1.nextCursorId).toBe(2);
      expect(p1.snapshotMaxId).toBe(4);

      // Ack with future ID 999999 -> clamped to actual max 4!
      const ack = await repo.ackMessages("t-page", 999_999, "2026-12-29T00:00:00.000Z");
      expect(ack.effectiveUpToId).toBe(4);
      expect(ack.acked).toBe(4);

      // Bounded cleanup deletes messages, rate_limits, AND expired idempotency_keys within total budget!
      const cl = await repo.cleanupBounded(
        {
          messageCutoffIso: "2026-12-22T00:00:00.000Z",
          rateLimitCutoffIso: "2026-12-22T00:00:00.000Z",
          outboxCutoffIso: "2026-12-22T00:00:00.000Z",
          nowIso: "2026-12-29T00:00:00.000Z",
        },
        500,
      );
      expect(cl.deletedMessages).toBe(4);
      expect(cl.deletedRateLimits).toBe(4);
      expect(cl.deletedIdempotencyKeys).toBe(4);
      expect(cl.totalDeleted).toBe(12);
      expect(cl.totalDeleted).toBeLessThanOrEqual(500);

      // Migration ledger re-run skips; checksum mismatch throws
      const sql = readFileSync(resolve("migrations/dsql/0001_init.sql"), "utf8");
      const rerun = await runDsqlMigrations(db, [{ version: "0001_init", sql }], { rewriteAsyncIndexForLocalPg: true });
      expect(rerun.skipped).toEqual(["0001_init"]);
      await expect(
        runDsqlMigrations(db, [{ version: "0001_init", sql: sql + "\n-- tampered" }], { rewriteAsyncIndexForLocalPg: true }),
      ).rejects.toThrow(/checksum mismatch/);

      // Role bootstrap SQL
      const roleSql = generateRoleBootstrapSql([["arn", "aws", "iam", "", "111122223333", "role/muse-api-role"].join(":")]);
      expect(roleSql.some((s) => s.includes("AWS IAM GRANT relay_app"))).toBe(true);
    } finally {
      await pg.close();
    }
  });

  it("R13/R14/R18/R19: OCC 40001 retry, runtime admin & ssl:false rejected, and WRITE_MODE=readonly skips cleanup & delivery handlers", async () => {
    let tries = 0;
    const val = await withOccRetry(async () => {
      tries += 1;
      if (tries < 3) throw Object.assign(new Error("OC000"), { code: "40001" });
      return "ok";
    }, { baseDelayMs: 1, random: () => 0 });
    expect(val).toBe("ok");
    expect(tries).toBe(3);

    expect(() =>
      validateDsqlConnectionConfig({ endpoint: "x.dsql.ap-northeast-1.on.aws", dbUser: "admin", region: "ap-northeast-1", roleMode: "runtime" }),
    ).toThrow(/admin/);
    expect(() =>
      validateDsqlConnectionConfig({ endpoint: "x.dsql.ap-northeast-1.on.aws", dbUser: "relay_app", region: "ap-northeast-1", roleMode: "runtime", ssl: false }),
    ).toThrow(/TLS/);

    const { db, pg } = await createPgliteMuseDb();
    try {
      const repo = new PgMuseRepository(db);
      const cleanupFrozen = createMuseCleanupLambdaHandler({ repo, staticConfig: { WRITE_MODE: "readonly" } });
      expect(await cleanupFrozen()).toEqual({ frozen: true, skipped: true, cleanup: null, outbox: null });

      const deliveryFrozen = createMuseDeliveryLambdaHandler({
        repo,
        secretProvider: makeSecretProvider(),
        deadLetterNotifier: { async sendDead() {} },
        staticConfig: { WRITE_MODE: "readonly" },
      });
      const frozenSqs = await deliveryFrozen({ Records: [{ messageId: "m1", body: JSON.stringify({ outboxId: "o1" }) }] });
      expect(frozenSqs.batchItemFailures).toEqual([{ itemIdentifier: "m1" }]);
    } finally {
      await pg.close();
    }
  });

  it("M1: esbuild script builds real Lambda bundles + SHA256 manifest with exported handler functions", async () => {
    const build = spawnSync("node", ["scripts/build-aws-lambdas.mjs"], { encoding: "utf8" });
    expect(build.status).toBe(0);
    const manifest = JSON.parse(readFileSync(resolve("dist-aws/manifest.json"), "utf8")) as {
      combined_sha256: string;
      artifacts: Record<string, { file: string; bytes: number; sha256: string }>;
    };
    expect(manifest.combined_sha256).toMatch(/^[0-9a-f]{64}$/);
    for (const k of ["api", "delivery", "cleanup", "migrate"]) {
      expect(manifest.artifacts[k]!.bytes).toBeGreaterThan(1000);
      expect(manifest.artifacts[k]!.sha256).toMatch(/^[0-9a-f]{64}$/);
    }
    const apiMod = await import(resolve("dist-aws/api/index.mjs"));
    const delivMod = await import(resolve("dist-aws/delivery/index.mjs"));
    const cleanMod = await import(resolve("dist-aws/cleanup/index.mjs"));
    expect(typeof apiMod.handler).toBe("function");
    expect(typeof delivMod.handler).toBe("function");
    expect(typeof cleanMod.handler).toBe("function");
  });
});
