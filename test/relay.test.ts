import { createHmac } from "node:crypto";
import { afterEach, describe, expect, it, vi } from "vitest";
import { timingSafeEqual } from "../src/auth";
import { createApp } from "../src/index";
import type { Env } from "../src/types";
import { createSqliteD1 } from "./helpers/sqlite-d1";

const grokKey = "dummy-grok-relay";
const museKey = "dummy-muse-connector";
const webhookSecret = "dummy-webhook-signing-value";
const start = Date.parse("2026-01-31T03:00:00.000Z");
const minute = 60_000;
const day = 24 * 60 * minute;
const databases: ReturnType<typeof createSqliteD1>["sqlite"][] = [];

afterEach(() => {
  vi.restoreAllMocks();
  for (const database of databases.splice(0)) database.close();
});

function fixture(options: Parameters<typeof createApp>[0] = {}) {
  const { db, sqlite } = createSqliteD1();
  databases.push(sqlite);
  const clock = { time: start };
  const app = createApp({ now: () => new Date(clock.time), ...options });
  const env: Env = {
    DB: db,
    GROK_RELAY_KEY: grokKey,
    MUSE_CONNECTOR_KEY: museKey,
    GROK_WEBHOOK_SECRET: webhookSecret,
    BLOCKED_KEYWORDS: " SECRET_PROJECT, , ALPHA_CODE ",
  };
  const background: Promise<unknown>[] = [];
  const ctx: Pick<ExecutionContext, "waitUntil"> = {
    waitUntil: (promise) => { background.push(promise); },
  };
  function request(path: string, options: RequestInit = {}, key?: string) {
    const headers = new Headers(options.headers);
    if (key !== undefined) headers.set("Authorization", "Bearer " + key);
    return app.fetch(new Request("https://relay.example.test" + path, { ...options, headers }), env, ctx);
  }
  function post(path: string, data: unknown, key?: string) {
    return request(path, {
      method: "POST",
      headers: { "Content-Type": "application/json", Accept: "application/json, text/event-stream" },
      body: JSON.stringify(data),
    }, key);
  }
  function send(text: string, key = grokKey, thread_id?: string) {
    return post("/v1/messages", { text, thread_id }, key);
  }
  function count(table: "messages" | "threads" | "rate_limits") {
    return sqlite.prepare("SELECT COUNT(*) AS count FROM " + table).get()?.count;
  }
  function mcp(method: string, params?: object, id?: string | number) {
    return post("/mcp", { jsonrpc: "2.0", method, params, id }, grokKey);
  }
  return { app, env, ctx, clock, sqlite, background, request, post, send, count, mcp };
}

async function toolResult(response: Response) {
  expect(response.status).toBe(200);
  const envelope = await response.json<{
    jsonrpc: string;
    id: number | string;
    result: {
      content: { type: string; text: string }[];
      isError?: boolean;
      structuredContent?: unknown;
    };
  }>();
  expect(envelope.jsonrpc).toBe("2.0");
  expect(envelope.result.content[0]?.type).toBe("text");
  return {
    id: envelope.id,
    isError: envelope.result.isError,
    output: JSON.parse(envelope.result.content[0]!.text) as unknown,
  };
}

describe("public routes and authentication", () => {
  it("reports health and publishes only the four Muse OpenAPI operations", async () => {
    const relay = fixture();
    const health = await relay.request("/health");
    expect(health.status).toBe(200);
    expect(await health.json()).toEqual({ ok: true });

    const response = await relay.request("/openapi.json");
    expect(response.status).toBe(200);
    const spec = await response.json<{ openapi: string; paths: Record<string, object> }>();
    expect(spec.openapi).toBe("3.1.0");
    expect(Object.keys(spec.paths).sort()).toEqual(["/v1/ask", "/v1/messages", "/v1/messages/ack"]);
    expect(Object.keys(spec.paths["/v1/messages"]!).sort()).toEqual(["get", "post"]);
    expect(Object.keys(spec.paths["/v1/messages/ack"]!)).toEqual(["post"]);
    expect(Object.keys(spec.paths["/v1/ask"]!)).toEqual(["post"]);
    for (const hidden of ["/health", "/v1/signal", "/mcp", "GROK_RELAY_KEY"]) {
      expect(JSON.stringify(spec)).not.toContain(hidden);
    }

    relay.env.OPENAPI_REQUIRE_AUTH = "true";
    for (const key of [undefined, grokKey, "wrong-key"]) {
      expect((await relay.request("/openapi.json", {}, key)).status).toBe(401);
    }
    expect((await relay.request("/openapi.json", {}, museKey)).status).toBe(200);
    expect((await relay.request("/missing")).status).toBe(404);
  });

  it("requires the appropriate relay or connector credentials on protected routes", async () => {
    const relay = fixture();
    for (const key of [undefined, "wrong-key"]) {
      expect((await relay.post("/v1/messages", { text: "hello" }, key)).status).toBe(401);
      expect((await relay.request("/v1/messages", {}, key)).status).toBe(401);
      expect((await relay.post("/v1/messages/ack", { up_to_id: 1 }, key)).status).toBe(401);
    }
    for (const key of [undefined, grokKey, "wrong-key"]) {
      expect((await relay.post("/v1/ask", { text: "hello" }, key)).status).toBe(401);
    }
    for (const key of [undefined, museKey, "wrong-key"]) {
      expect((await relay.post("/mcp", { jsonrpc: "2.0", id: 1, method: "ping" }, key)).status).toBe(401);
    }
    expect((await relay.request("/v1/messages?token=" + museKey)).status).toBe(401);
  });

  it("compares the complete UTF-8 input, including different byte lengths", () => {
    expect(timingSafeEqual("日🧪", "日🧪")).toBe(true);
    expect(timingSafeEqual("", "")).toBe(true);
    expect(timingSafeEqual("日🧪", "")).toBe(false);
    expect(timingSafeEqual("", "日🧪")).toBe(false);
    expect(timingSafeEqual("é", "e\u0301")).toBe(false);
    expect(timingSafeEqual("dummy-key", "dummy-key\0")).toBe(false);
    expect(timingSafeEqual("dummy-key", "dumMy-key")).toBe(false);
  });
});

describe("messages, acknowledgements, and signals", () => {
  it("assigns authenticated senders and lists only opposite-party messages in order", async () => {
    const relay = fixture();
    const first = await relay.post("/v1/messages", { text: "First prompt", sender: "muse" }, grokKey);
    expect(first.status).toBe(201);
    const { id, thread_id, hop_count } = await first.json<{ id: number; thread_id: string; hop_count: number }>();
    expect(thread_id).toMatch(/^[\da-f]{8}-[\da-f]{4}-4[\da-f]{3}-[89ab][\da-f]{3}-[\da-f]{12}$/i);
    expect(hop_count).toBe(1);
    const second = await relay.post("/v1/messages", { text: "First reply", thread_id, sender: "grok" }, museKey);
    expect(second.status).toBe(201);
    expect(await second.json()).toEqual({ id: id + 1, thread_id, hop_count: 2 });
    expect((await relay.send("Follow-up prompt", grokKey, thread_id)).status).toBe(201);
    expect((await relay.send("Separate prompt", grokKey, "other-thread")).status).toBe(201);

    const response = await relay.request("/v1/messages?thread_id=" + thread_id, {}, museKey);
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({ messages: [
      { id, thread_id, sender: "grok", text: "First prompt", created_at: new Date(start).toISOString() },
      { id: id + 2, thread_id, sender: "grok", text: "Follow-up prompt", created_at: new Date(start).toISOString() },
    ] });
    const filtered = await relay.request("/v1/messages?since=" + id + "&limit=0", {}, museKey);
    expect(await filtered.json()).toEqual({ messages: [expect.objectContaining({ id: id + 2 })] });
    const grok = await relay.request("/v1/messages", {}, grokKey);
    expect(await grok.json()).toEqual({ messages: [expect.objectContaining({ id: id + 1, sender: "muse", text: "First reply" })] });
  });

  it("validates JSON and request fields without saving invalid messages", async () => {
    const relay = fixture();
    for (const body of [undefined, "{", "null", "[]", '{"text":""}', JSON.stringify({ text: "  \t  " }), '{"text":24}', '{}', '{"text":"Hello","thread_id":3}']) {
      expect((await relay.request("/v1/messages", { method: "POST", body }, grokKey)).status).toBe(400);
    }
    for (const body of [{}, { up_to_id: 0 }, { up_to_id: -1 }, { up_to_id: 1.5 }, { up_to_id: "1" }]) {
      expect((await relay.post("/v1/messages/ack", body, museKey)).status).toBe(400);
    }
    for (const since of ["-1", "1.5", "abc"]) {
      expect((await relay.request("/v1/messages?since=" + since, {}, museKey)).status).toBe(400);
    }
    expect((await relay.post("/v1/ask", { text: "   " }, museKey)).status).toBe(400);
    expect(relay.count("messages")).toBe(0);
    expect(relay.count("threads")).toBe(0);
    expect(relay.count("rate_limits")).toBe(0);
  });

  it("caps list limits at 20 and defaults to 20 items", async () => {
    const relay = fixture();
    const insert = relay.sqlite.prepare("INSERT INTO messages (thread_id, sender, body, created_at) VALUES (?, ?, ?, ?)");
    for (let index = 0; index < 21; index++) {
      insert.run("limit-thread", "grok", "Synthetic message", new Date(start).toISOString());
    }
    for (const query of ["", "?limit=500"]) {
      const response = await relay.request("/v1/messages" + query, {}, museKey);
      const { messages } = await response.json<{ messages: { id: number }[] }>();
      expect(messages.map(({ id }) => id)).toEqual(Array.from({ length: 20 }, (_, index) => index + 1));
    }
  });

  it("acknowledges each recipient independently and updates the public signal", async () => {
    const relay = fixture();
    const empty = { has_unread: false, unread: 0, latest_id: 0, latest_at: null };
    expect(await (await relay.request("/v1/signal")).json()).toEqual(empty);
    await relay.send("Synthetic Grok prompt", grokKey, "signal-thread");
    relay.clock.time += 1_000;
    await relay.send("Synthetic Muse reply", museKey, "signal-thread");
    relay.clock.time += 1_000;
    await relay.send("Synthetic Grok follow-up", grokKey, "signal-thread");
    expect(await (await relay.request("/v1/signal")).json()).toEqual({
      has_unread: true, unread: 2, latest_id: 3, latest_at: new Date(relay.clock.time).toISOString(),
    });
    expect(await (await relay.post("/v1/messages/ack", { up_to_id: 3 }, grokKey)).json()).toEqual({ ok: true, up_to_id: 3, updated: 1 });
    expect(await (await relay.post("/v1/messages/ack", { up_to_id: 2 }, museKey)).json()).toEqual({ ok: true, up_to_id: 2, updated: 1 });
    expect(await (await relay.post("/v1/messages/ack", { up_to_id: 2 }, museKey)).json()).toEqual({ ok: true, up_to_id: 2, updated: 0 });
    expect(await (await relay.request("/v1/messages?unread_only=1", {}, grokKey)).json()).toEqual({ messages: [] });
    expect(await (await relay.request("/v1/messages?unread_only=1", {}, museKey)).json()).toEqual({
      messages: [expect.objectContaining({ id: 3, sender: "grok" })],
    });
    expect(await (await relay.request("/v1/signal")).json()).toEqual({
      has_unread: true, unread: 1, latest_id: 3, latest_at: new Date(relay.clock.time).toISOString(),
    });
    await relay.post("/v1/messages/ack", { up_to_id: 3 }, museKey);
    expect(await (await relay.request("/v1/signal")).json()).toEqual(empty);
  });
});

describe("Muse Hook signal", () => {
  it("returns only the unread Grok metadata without Authorization", async () => {
    const relay = fixture();
    const path = "/v1/signal";
    const empty = { has_unread: false, unread: 0, latest_id: 0, latest_at: null };
    expect(await (await relay.request(path)).json()).toEqual(empty);

    const message = "Synthetic Grok message for the hook";
    expect((await relay.send("Earlier unread Grok message")).status).toBe(201);
    relay.clock.time += 1_000;
    expect((await relay.send(message)).status).toBe(201);
    const latestAt = new Date(relay.clock.time).toISOString();
    relay.clock.time += 1_000;
    expect((await relay.send("Later Muse reply", museKey)).status).toBe(201);

    const response = await relay.request(path);
    expect(response.status).toBe(200);
    const body = await response.text();
    expect(body).not.toContain(message);
    expect(JSON.parse(body)).toEqual({ has_unread: true, unread: 2, latest_id: 2, latest_at: latestAt });

    expect((await relay.post("/v1/messages/ack", { up_to_id: 2 }, museKey)).status).toBe(200);
    expect(await (await relay.request(path)).json()).toEqual(empty);
  });

  it.each(["old-slug-check", "anything", "", "old-slug-check/extra", "%ZZ"])("returns 404 for signal subpath %s", async (segment) => {
    const relay = fixture();
    Object.assign(relay.env, { MUSE_SIGNAL_SLUG: "old-slug-check" });
    const response = await relay.request(`/v1/signal/${segment}`);
    expect(response.status).toBe(404);
    expect(await response.json()).toEqual({ error: "not_found" });
  });

  it.each(["POST", "HEAD"])("returns 405 for %s on the public signal", async (method) => {
    const relay = fixture();
    const response = await relay.request("/v1/signal", { method });
    expect(response.status).toBe(405);
    expect(response.headers.get("Allow")).toBe("GET");
  });

  it("keeps the rejected slug and message body out of console.log", async () => {
    const log = vi.spyOn(console, "log").mockImplementation(() => {});
    const relay = fixture();
    const rejectedSlug = "rejected-muse-hook-slug";
    const message = "Synthetic message body for the logging test";
    expect((await relay.send(message)).status).toBe(201);
    expect((await relay.request("/v1/signal")).status).toBe(200);
    expect((await relay.request(`/v1/signal/${rejectedSlug}`)).status).toBe(404);

    const logged = JSON.stringify(log.mock.calls);
    for (const value of [rejectedSlug, message]) {
      expect(logged).not.toContain(value);
    }
  });
});

describe("Grok content guard", () => {
  it.each([
    ["email", "Reach the dummy address alice@example.com"],
    ["phone_jp", "Synthetic mobile number 070-0000-0000"],
    ["phone_jp", "Synthetic mobile number 08000000000"],
    ["phone_jp", "Synthetic mobile number 090-0000-0000"],
    ["phone_jp", "Synthetic IP number 05000000000"],
    ["phone_jp", "Synthetic toll-free number 0120-000-000"],
    ["phone_jp", "Synthetic toll-free number 0800-000-0000"],
    ["phone_jp", "Synthetic city number 03-0000-0000"],
    ["phone_jp", "Synthetic city number 011-000-0000"],
    ["phone_jp", "Synthetic city number 0123-00-0000"],
    ["phone_jp", "Synthetic city number 0110000000"],
    ["address_jp", "仮の住所 〒000-0000 東京都架空区架空町"],
    ["address_jp", "000-0000 大阪府架空町"],
    ["credit_card", "Example card 4242-4242-4242-4242"],
    ["credit_card", "Example card 4111 1111 1111 1111"],
    ["bank_or_pin", "架空の口座番号は 9876543 です"],
    ["bank_or_pin", "Test PIN is 9999"],
    ["bank_or_pin", "Example bank account 999999"],
    ["secret_token", "Example token sk-dummy-only"], // public-safety: allow-dummy
    ["secret_token", "Example token ghp_dummy_only"], // public-safety: allow-dummy
    ["secret_token", "Example token gho_dummy_only"], // public-safety: allow-dummy
    ["secret_token", "Example token mgst_dummy_only"], // public-safety: allow-dummy
    ["secret_token", "Example key AKIA" + "0".repeat(16)],
    ["secret_token", "Example Authorization: Bearer dummy-only"],
    ["secret_token", "Example key header -----BEGIN RSA PRIVATE KEY-----"], // public-safety: allow-dummy
    ["blocked_keyword", "Marker secret_project found"],
    ["blocked_keyword", "Marker alpha_code found"],
  ])("blocks %s before creating any relay records (%s)", async (category, message) => {
    vi.spyOn(console, "log").mockImplementation(() => {});
    const relay = fixture();
    const response = await relay.post("/v1/messages", { text: message, sender: "muse" }, grokKey);
    expect(response.status).toBe(400);
    expect(await response.json()).toEqual({ error: "blocked_sensitive_content", category });
    for (const table of ["messages", "threads", "rate_limits"] as const) {
      expect(relay.count(table)).toBe(0);
    }
  });

  it("accepts non-Luhn 16-digit identifiers and postal codes without address indicators", async () => {
    const relay = fixture();
    expect((await relay.send("Dummy reference 4242 4242 4242 4241")).status).toBe(201);
    expect((await relay.send("Dummy reference 4242424242424241")).status).toBe(201);
    expect((await relay.send("A dummy postal code by itself, 000-0000")).status).toBe(201);
    expect(relay.count("messages")).toBe(3);
  });

  it("applies the guard only to authenticated Grok requests", async () => {
    const relay = fixture();
    const response = await relay.post("/v1/messages", { text: "Dummy alice@example.com", sender: "grok" }, museKey);
    expect(response.status).toBe(201);
    expect(relay.sqlite.prepare("SELECT sender FROM messages").get()).toEqual({ sender: "muse" });
  });
});

describe("send quotas", () => {
  it("rolls back the thread update and quota when the message insert fails", async () => {
    const relay = fixture();
    expect((await relay.send("Initial message", grokKey, "rollback-thread")).status).toBe(201);
    relay.sqlite.exec(`
      CREATE TRIGGER reject_test_message BEFORE INSERT ON messages
      BEGIN SELECT RAISE(ABORT, 'Synthetic insert failure'); END;
    `);
    const log = vi.spyOn(console, "error").mockImplementation(() => {});
    const response = await relay.send("Failed write", grokKey, "rollback-thread");
    expect(response.status).toBe(500);
    expect(relay.count("messages")).toBe(1);
    expect(relay.count("rate_limits")).toBe(1);
    expect(relay.sqlite.prepare("SELECT hop_count FROM threads WHERE id = ?").get("rollback-thread"))
      .toEqual({ hop_count: 1 });
    expect(log).toHaveBeenCalledWith(JSON.stringify({ event: "request_failed" }));
  });

  it("saves six hops then rejects further sends across both REST and MCP", async () => {
    const relay = fixture();
    for (let hop = 1; hop <= 6; hop++) {
      const response = await relay.send("Hop test", hop % 2 ? grokKey : museKey, "hop-thread");
      expect(response.status).toBe(201);
      expect(await response.json()).toEqual({ id: hop, thread_id: "hop-thread", hop_count: hop });
    }
    const response = await relay.send("Seventh hop", museKey, "hop-thread");
    expect(response.status).toBe(429);
    expect(await response.json()).toEqual({ error: "max_hops_exceeded" });
    const mcp = await toolResult(await relay.mcp("tools/call", {
      name: "send_to_muse",
      arguments: { text: "Another blocked hop", thread_id: "hop-thread" },
    }, 1));
    expect(mcp.isError).toBe(true);
    expect(mcp.output).toEqual(expect.objectContaining({ error: "max_hops_exceeded" }));
    expect(relay.count("messages")).toBe(6);
    expect(relay.count("rate_limits")).toBe(6);
    expect(relay.sqlite.prepare("SELECT hop_count FROM threads WHERE id = ?").get("hop-thread")).toEqual({ hop_count: 6 });
  });

  it("enforces the minute limit under concurrent sends and maintains separate sender quotas", async () => {
    const relay = fixture();
    const responses = await Promise.all(Array.from({ length: 6 }, () => relay.send("Minute limit test")));
    const statuses = responses.map(response => response.status).sort();
    expect(statuses).toEqual([201, 201, 201, 201, 201, 429]);
    const rejected = responses.find(response => response.status === 429)!;
    expect(await rejected.json()).toEqual({ error: "rate_limit_exceeded" });
    expect(relay.count("threads")).toBe(5);
    expect(relay.count("messages")).toBe(5);
    expect(relay.count("rate_limits")).toBe(5);
    expect((await relay.send("Muse still has quota", museKey)).status).toBe(201);

    const mcp = await toolResult(await relay.mcp("tools/call", {
      name: "send_to_muse",
      arguments: { text: "Try the same minute through MCP" },
    }, 1));
    expect(mcp.isError).toBe(true);
    expect(mcp.output).toEqual(expect.objectContaining({ error: "rate_limit_exceeded" }));
    relay.clock.time += minute + 1_000;
    expect((await relay.send("One minute has elapsed")).status).toBe(201);
  });

  it("enforces a rolling limit of 30 messages per hour", async () => {
    const relay = fixture();
    for (let batch = 0; batch < 6; batch++) {
      relay.clock.time = start + batch * 2 * minute;
      for (let message = 0; message < 5; message++) {
        expect((await relay.send("Hourly limit test")).status).toBe(201);
      }
    }
    relay.clock.time = start + 59 * minute;
    const rejected = await relay.send("Thirty-first message");
    expect(rejected.status).toBe(429);
    expect(await rejected.json()).toEqual({ error: "rate_limit_exceeded" });
    expect(relay.count("rate_limits")).toBe(30);
    relay.clock.time = start + 60 * minute + 1_000;
    expect((await relay.send("First batch has passed the window")).status).toBe(201);
  });
});

describe("webhooks and ask", () => {
  it.each<[string | undefined, string, string | null]>([
    ["X-Relay-Test: dummy-value", "X-Relay-Test", "dummy-value"],
    ["Bearer dummy-hook-auth", "Authorization", "Bearer dummy-hook-auth"],
    [undefined, "Authorization", null],
  ])("signs metadata and dispatches it through waitUntil (custom header %s)", async (configured, header, value) => {
    let resolveDelivery!: (response: Response) => void;
    const delivery = new Promise<Response>(resolve => { resolveDelivery = resolve; });
    const fetchImpl = vi.fn<typeof fetch>().mockReturnValue(delivery);
    const relay = fixture({ fetchImpl });
    relay.env.GROK_WEBHOOK_URL = "https://bot.example.test/hook";
    relay.env.GROK_WEBHOOK_AUTH_HEADER = configured;
    const message = "A synthetic webhook payload must omit this body";

    try {
      expect((await relay.send("Grok does not trigger a webhook")).status).toBe(201);
      expect(relay.background).toHaveLength(0);
      const response = await relay.send(message, museKey, "webhook-thread");
      expect(response.status).toBe(201);
      expect(relay.background).toHaveLength(1);
      await vi.waitFor(() => expect(fetchImpl).toHaveBeenCalledOnce());
      const [input, init] = fetchImpl.mock.calls[0]!;
      const request = new Request(input, init);
      const raw = await request.text();
      expect(request.method).toBe("POST");
      expect(request.url).toBe(relay.env.GROK_WEBHOOK_URL);
      expect(request.headers.get(header)).toBe(value);
      expect(raw).not.toContain(message);
      expect(JSON.parse(raw)).toEqual({
        event: "muse.message.created", thread_id: "webhook-thread", message_id: 2,
        created_at: new Date(start).toISOString(),
      });
      const timestamp = Math.floor(start / 1_000);
      const digest = createHmac("sha256", webhookSecret).update(timestamp + "." + raw).digest("hex");
      expect(request.headers.get("X-Webhook-Signature")).toBe("t=" + timestamp + ",v1=" + digest);
    } finally {
      resolveDelivery(new Response(null, { status: 204 }));
      await Promise.all(relay.background);
    }
  });

  it("passes redirect manual to the webhook fetch", async () => {
    const fetchImpl = vi.fn<typeof fetch>().mockResolvedValue(new Response(null, { status: 200 }));
    const relay = fixture({ fetchImpl });
    relay.env.GROK_WEBHOOK_URL = "https://bot.example.test/hook";
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    expect((await relay.send("Manual redirect option", museKey, "webhook-thread")).status).toBe(201);
    await Promise.all(relay.background);
    expect(fetchImpl).toHaveBeenCalledOnce();
    expect(fetchImpl.mock.calls[0]![1]).toEqual(expect.objectContaining({ method: "POST", redirect: "manual" }));
    expect(warn).not.toHaveBeenCalled();
  });

  it.each([301, 302, 307, 308])("treats a %i redirect response as a webhook failure", async (status) => {
    const fetchImpl = vi.fn<typeof fetch>().mockResolvedValue(new Response(null, { status }));
    const relay = fixture({ fetchImpl });
    relay.env.GROK_WEBHOOK_URL = "https://bot.example.test/hook";
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    expect((await relay.send("Redirect is a failure", museKey, "webhook-thread")).status).toBe(201);
    await Promise.all(relay.background);
    expect(warn).toHaveBeenCalledOnce();
    expect(JSON.parse(warn.mock.calls[0]![0] as string)).toEqual({ event: "webhook_failed", status, reason: "redirect" });
  });

  it("logs only the error type when the webhook fetch throws", async () => {
    const fetchImpl = vi.fn<typeof fetch>().mockRejectedValue(
      new TypeError("failed for https://bot.example.test/hook with " + webhookSecret),
    );
    const relay = fixture({ fetchImpl });
    relay.env.GROK_WEBHOOK_URL = "https://bot.example.test/hook";
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const message = "Body must not appear in logs";
    expect((await relay.send(message, museKey, "webhook-thread")).status).toBe(201);
    await Promise.all(relay.background);
    expect(warn).toHaveBeenCalledOnce();
    const logged = warn.mock.calls[0]![0] as string;
    expect(JSON.parse(logged)).toEqual({ event: "webhook_failed", error: "TypeError" });
    expect(logged).not.toContain(webhookSecret);
    expect(logged).not.toContain("bot.example.test");
    expect(logged).not.toContain(message);
  });

  it("returns the first new Grok reply in the ask thread and sends a Muse webhook", async () => {
    const relay = fixture({
      askTimeoutMs: 500,
      askPollIntervalMs: 5,
      fetchImpl: vi.fn<typeof fetch>().mockResolvedValue(new Response(null, { status: 204 })),
    });
    relay.env.GROK_WEBHOOK_URL = "https://bot.example.test/hook";
    await relay.send("Old reply", grokKey, "ask-thread");
    const ask = relay.post("/v1/ask", { text: "Ask question", thread_id: "ask-thread", sender: "grok" }, museKey);
    await vi.waitFor(() => expect(relay.count("messages")).toBe(2), { interval: 5 });
    const museFollowUp = await relay.send("A Muse follow-up", museKey, "ask-thread");
    expect(museFollowUp.status).toBe(201);
    await relay.send("Unrelated response", grokKey, "different-thread");
    const sent = await relay.send("Expected reply", grokKey, "ask-thread");
    expect(sent.status).toBe(201);
    const response = await ask;

    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({
      thread_id: "ask-thread", request_id: 2, status: "replied",
      reply: { id: 5, thread_id: "ask-thread", sender: "grok", text: "Expected reply", created_at: new Date(start).toISOString() },
    });
    expect(relay.background).toHaveLength(2);
    await Promise.all(relay.background);
  });

  it("returns pending after the ask timeout and saves exactly one request", async () => {
    const relay = fixture({ askTimeoutMs: 20, askPollIntervalMs: 5 });
    const response = await relay.post("/v1/ask", { text: "Pending question" }, museKey);
    expect(response.status).toBe(202);
    const result = await response.json<{ thread_id: string; status: string }>();
    expect(result).toEqual({ thread_id: expect.any(String), status: "pending" });
    expect(relay.sqlite.prepare("SELECT sender, thread_id, body FROM messages").get()).toEqual({
      sender: "muse", thread_id: result.thread_id, body: "Pending question",
    });
  });

  it("shares REST hop and rate limits before polling for an ask reply", async () => {
    const relay = fixture({ askTimeoutMs: 20, askPollIntervalMs: 5 });
    for (let hop = 0; hop < 6; hop++) {
      expect((await relay.send("Fill the ask thread", hop % 2 ? museKey : grokKey, "full-ask-thread")).status).toBe(201);
    }
    const hopLimited = await relay.post("/v1/ask", { text: "Question over the hop limit", thread_id: "full-ask-thread" }, museKey);
    expect(hopLimited.status).toBe(429);
    expect(await hopLimited.json()).toEqual({ error: "max_hops_exceeded" });
    expect((await relay.send("Use the next Muse quota slot", museKey)).status).toBe(201);
    expect((await relay.send("Use the last Muse quota slot", museKey)).status).toBe(201);
    const rateLimited = await relay.post("/v1/ask", { text: "Question over the sender quota" }, museKey);
    expect(rateLimited.status).toBe(429);
    expect(await rateLimited.json()).toEqual({ error: "rate_limit_exceeded" });
    expect(relay.count("messages")).toBe(8);
  });
});

describe("MCP", () => {
  it("initializes, accepts the initialized notification, supports ping, and exposes exactly three tools", async () => {
    const relay = fixture();
    const initialized = await relay.mcp("initialize", {
      protocolVersion: "2025-03-26",
      capabilities: {},
      clientInfo: { name: "synthetic-client", version: "0.0.0" },
    }, "init");
    expect(initialized.status).toBe(200);
    expect(await initialized.json()).toEqual(expect.objectContaining({
      jsonrpc: "2.0",
      id: "init",
      result: expect.objectContaining({
        protocolVersion: expect.any(String),
        capabilities: expect.objectContaining({ tools: expect.any(Object) }),
        serverInfo: expect.objectContaining({ name: expect.any(String), version: expect.any(String) }),
      }),
    }));

    const notification = await relay.mcp("notifications/initialized");
    expect(notification.status).toBe(202);
    expect(await notification.text()).toBe("");

    const ping = await relay.mcp("ping", undefined, 0);
    expect(ping.status).toBe(200);
    expect(await ping.json()).toEqual({ jsonrpc: "2.0", id: 0, result: {} });
    const listed = await relay.mcp("tools/list", {}, 1);
    expect(listed.status).toBe(200);
    const { result } = await listed.json<{ result: { tools: { name: string; inputSchema: object }[] } }>();
    expect(result.tools.map(tool => tool.name).sort()).toEqual(["check_muse_messages", "mark_read", "send_to_muse"]);
    for (const { inputSchema } of result.tools) {
      expect(inputSchema).toEqual(expect.objectContaining({ type: "object", properties: expect.any(Object) }));
    }
  });

  it("shares Grok persistence, guarding, filtering and acknowledgements with REST", async () => {
    vi.spyOn(console, "log").mockImplementation(() => {});
    const relay = fixture();
    const call = async (name: string, args: object, id = 1) => toolResult(await relay.mcp("tools/call", { name, arguments: args }, id));
    const sent = await call("send_to_muse", { text: "Synthetic MCP prompt", sender: "muse", thread_id: "mcp-thread" });
    expect(sent).toMatchObject({ id: 1, output: { id: 1, thread_id: "mcp-thread", hop_count: 1 } });
    expect(sent.isError).not.toBe(true);

    const blocked = await call("send_to_muse", { text: "Dummy email alice@example.com" }, 2);
    expect(blocked).toEqual({
      id: 2, isError: true,
      output: expect.objectContaining({ error: "blocked_sensitive_content", category: "email" }),
    });
    expect(relay.count("messages")).toBe(1);
    expect(relay.count("rate_limits")).toBe(1);
    const museList = await relay.request("/v1/messages", {}, museKey);
    expect(await museList.json()).toEqual({ messages: [expect.objectContaining({ id: 1, sender: "grok" })] });

    await relay.send("An unrelated Muse response", museKey, "different-thread");
    await relay.send("A Muse response", museKey, "mcp-thread");
    const query = { since: 1, thread_id: "mcp-thread", unread_only: true, limit: 1 };
    const received = await call("check_muse_messages", query, 3);
    expect(received.output).toEqual({ messages: [expect.objectContaining({ id: 3, sender: "muse", text: "A Muse response" })] });
    const marked = await call("mark_read", { up_to_id: 3 }, 4);
    expect(marked.output).toEqual({ ok: true, up_to_id: 3, updated: 2 });
    expect((await call("check_muse_messages", query, 5)).output).toEqual({ messages: [] });
    const rest = await relay.request("/v1/messages?unread_only=1", {}, grokKey);
    expect(await rest.json()).toEqual({ messages: [] });
  });

  it("returns JSON-RPC errors for parse failures and unknown methods, and rejects invalid tool arguments", async () => {
    const relay = fixture();
    const malformed = await relay.request("/mcp", {
      method: "POST", body: "{", headers: { "Content-Type": "application/json", Accept: "application/json, text/event-stream" },
    }, grokKey);
    expect(await malformed.json()).toEqual(expect.objectContaining({
      jsonrpc: "2.0", id: null, error: expect.objectContaining({ code: -32700 }),
    }));
    const unknown = await relay.mcp("does/not/exist", {}, "unknown");
    expect(await unknown.json()).toEqual(expect.objectContaining({
      jsonrpc: "2.0", id: "unknown", error: expect.objectContaining({ code: -32601 }),
    }));
    const invalid = await relay.mcp("tools/call", { name: "mark_read", arguments: { up_to_id: 0 } }, 5);
    const payload = await invalid.json<{ result?: { isError?: boolean }; error?: { code: number } }>();
    expect(payload.result?.isError ?? (payload.error?.code === -32602)).toBe(true);
    expect(relay.count("messages")).toBe(0);
  });
});

describe("scheduled cleanup and log privacy", () => {
  it("removes expired messages, empty old threads, and old quota entries at their respective boundaries", async () => {
    const relay = fixture();
    const old = new Date(start - 30 * day - 1).toISOString();
    const cutoff = new Date(start - 30 * day).toISOString();
    const recent = new Date(start - day).toISOString();
    const addThread = relay.sqlite.prepare("INSERT INTO threads (id, created_at, updated_at) VALUES (?, ?, ?)");
    addThread.run("old-empty", old, old);
    addThread.run("old-message", old, old);
    addThread.run("old-with-recent-message", old, old);
    addThread.run("cutoff-message", cutoff, cutoff);
    addThread.run("recent-empty", recent, recent);
    const addMessage = relay.sqlite.prepare("INSERT INTO messages (thread_id, sender, body, created_at) VALUES (?, ?, ?, ?)");
    addMessage.run("old-message", "grok", "Expired test message", old);
    addMessage.run("old-with-recent-message", "muse", "Recent test message", recent);
    addMessage.run("cutoff-message", "grok", "Boundary test message", cutoff);
    relay.clock.time = start - 2 * 60 * minute - minute;
    await relay.send("Expired quota entry", grokKey, "quota-test");
    relay.clock.time = start - 2 * 60 * minute + minute;
    await relay.send("Current quota entry", grokKey, "quota-test");
    relay.clock.time = start;

    await relay.app.scheduled({ cron: "0 3 * * *", scheduledTime: start, noRetry() {} }, relay.env, relay.ctx);
    await Promise.all(relay.background);

    expect(relay.sqlite.prepare("SELECT thread_id FROM messages ORDER BY thread_id").all()).toEqual([
      { thread_id: "cutoff-message" }, { thread_id: "old-with-recent-message" },
      { thread_id: "quota-test" }, { thread_id: "quota-test" },
    ]);
    expect(relay.sqlite.prepare("SELECT id FROM threads ORDER BY id").all()).toEqual([
      { id: "cutoff-message" }, { id: "old-with-recent-message" },
      { id: "quota-test" }, { id: "recent-empty" },
    ]);
    expect(relay.count("rate_limits")).toBe(1);
  });

  it("emits JSON metadata without including bodies in normal, blocked, ask, or MCP flows", async () => {
    const log = vi.spyOn(console, "log").mockImplementation(() => {});
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const error = vi.spyOn(console, "error").mockImplementation(() => {});
    const relay = fixture({ askTimeoutMs: 15, askPollIntervalMs: 5 });
    const normal = "normal private sample body";
    const blocked = "blocked private sample body alice@example.com";
    const ask = "ask private sample body";
    const mcp = "MCP private sample body";
    const mcpBlocked = "MCP blocked private sample body with alpha_code";

    expect((await relay.send(normal)).status).toBe(201);
    expect((await relay.send(blocked)).status).toBe(400);
    expect((await relay.post("/v1/ask", { text: ask }, museKey)).status).toBe(202);
    expect((await toolResult(await relay.mcp("tools/call", { name: "send_to_muse", arguments: { text: mcp } }, 1))).isError).not.toBe(true);
    expect((await toolResult(await relay.mcp("tools/call", { name: "send_to_muse", arguments: { text: mcpBlocked } }, 2))).isError).toBe(true);

    const calls = [...log.mock.calls, ...warn.mock.calls, ...error.mock.calls];
    expect(calls.length).toBeGreaterThanOrEqual(2);
    for (const call of calls) {
      expect(call).toEqual([expect.any(String)]);
      const line = String(call[0]);
      const metadata = JSON.parse(line);
      expect(metadata).toEqual(expect.objectContaining({ event: expect.any(String) }));
      expect(Object.keys(metadata)).not.toEqual(expect.arrayContaining(["body"]));
      expect(Object.keys(metadata)).not.toEqual(expect.arrayContaining(["text"]));
      for (const body of [normal, blocked, ask, mcp, mcpBlocked]) {
        expect(line).not.toContain(body);
      }
    }
  });
});
