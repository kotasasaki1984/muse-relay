import { authenticateSender, isSignalAuthorized } from "./auth";
import { handleAwsMcpRequest } from "./mcp";
import type { MuseAwsConfig, MuseRepository, OutboxNotifier, Sender } from "./ports";
import { validateWebhookUrlStatic } from "./ssrf";

export const MAX_ASK_WAIT_SEC = 20;
export const DEFAULT_ASK_WAIT_SEC = 15;
export const RATE_LIMIT_WINDOW_MS = 60_000;
export const RATE_LIMIT_MAX_PER_MIN = 30;
export const OUTBOX_TTL_MS = 24 * 60 * 60 * 1000;
export const IDEMPOTENCY_TTL_MS = 24 * 60 * 60 * 1000;
export const MAX_BODY_CHARS = 32_000;

export interface CreateMuseAwsAppOptions {
  repo: MuseRepository;
  config: MuseAwsConfig;
  outboxNotifier: OutboxNotifier;
  now?: () => Date;
  sleep?: (ms: number) => Promise<void>;
  /** Timestamp (ms) captured at Lambda invocation entry, BEFORE SSM secret fetch (R4). */
  requestStartMs?: number;
}

function json(data: unknown, status = 200, extraHeaders: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "Content-Type": "application/json", ...extraHeaders },
  });
}

function isValidThreadId(id: string): boolean {
  return /^[a-zA-Z0-9._-]{1,128}$/.test(id);
}

function assertWritable(config: MuseAwsConfig): Response | null {
  if (config.WRITE_MODE === "readonly") {
    return json({ error: "write_frozen" }, 503);
  }
  return null;
}

export function createMuseAwsApp(options: CreateMuseAwsAppOptions) {
  const { repo, config, outboxNotifier } = options;
  const now = options.now ?? (() => new Date());
  const sleep = options.sleep ?? ((ms: number) => new Promise((r) => setTimeout(r, ms)));

  async function doPostMessage(
    sender: Sender,
    threadId: string,
    bodyText: string,
    idempotencyKey?: string | null,
  ): Promise<
    | { ok: true; status: number; data: Record<string, unknown> }
    | { ok: false; status: number; error: string }
  > {
    if (config.WRITE_MODE === "readonly") return { ok: false, status: 503, error: "write_frozen" };
    if (!isValidThreadId(threadId)) return { ok: false, status: 400, error: "invalid_thread_id" };
    if (typeof bodyText !== "string" || bodyText.length === 0 || bodyText.length > MAX_BODY_CHARS) {
      return { ok: false, status: 400, error: "invalid_body" };
    }

    const nowDate = now();
    const nowMs = nowDate.getTime();
    const nowIso = nowDate.toISOString();
    const windowStartIso = new Date(nowMs - RATE_LIMIT_WINDOW_MS).toISOString();

    // M7: validate webhook URL statically before persisting in outbox (never store URLs with embedded creds/secret query params)
    let outboxSpec: {
      id: string;
      eventId: string;
      destinationUrl: string;
      payloadBuilder: (messageId: number) => string;
      expiresAtIso: string;
    } | null = null;

    if (sender === "muse" && config.GROK_WEBHOOK_URL) {
      const check = validateWebhookUrlStatic(config.GROK_WEBHOOK_URL, {
        allowedHostsCsv: config.WEBHOOK_ALLOWED_HOSTS,
        requireAllowlist: true,
      });
      if (check.ok) {
        const outboxId = `out_${crypto.randomUUID()}`;
        const eventId = `evt_${crypto.randomUUID()}`;
        outboxSpec = {
          id: outboxId,
          eventId,
          destinationUrl: check.url.toString(),
          expiresAtIso: new Date(nowMs + OUTBOX_TTL_MS).toISOString(),
          payloadBuilder: (messageId: number) =>
            JSON.stringify({
              event: "message.created",
              event_id: eventId,
              thread_id: threadId,
              message_id: messageId,
              sender,
              body: bodyText,
              created_at: nowIso,
            }),
        };
      }
    }

    const res = await repo.postMessage({
      threadId,
      sender,
      body: bodyText,
      nowIso,
      rateLimitWindowStartIso: windowStartIso,
      rateLimitMax: RATE_LIMIT_MAX_PER_MIN,
      idempotencyKey: idempotencyKey?.trim() || null,
      idempotencyExpiresAtIso: new Date(nowMs + IDEMPOTENCY_TTL_MS).toISOString(),
      outbox: outboxSpec,
    });

    if (!res.ok) {
      if (res.reason === "rate_limited") return { ok: false, status: 429, error: "rate_limited" };
      return { ok: false, status: 409, error: "idempotency_key_conflict" };
    }

    if (!res.replayed && res.outboxId) {
      // Best-effort fast-path SQS notify; sweeper guarantees delivery even if SQS enqueue fails.
      try {
        await outboxNotifier.enqueue(res.outboxId);
      } catch {
        // Outbox row is durably committed in DB; 5-min sweeper will pick it up.
      }
    }

    return {
      ok: true,
      status: res.replayed ? 200 : 201,
      data: {
        message: res.message,
        replayed: res.replayed,
        request_id: idempotencyKey?.trim() || `msg_${res.message.id}`,
      },
    };
  }

  async function doAsk(
    sender: Sender,
    threadId: string,
    bodyText: string,
    timeoutSecRaw?: number,
    idempotencyKey?: string | null,
  ): Promise<{ status: number; data: Record<string, unknown> }> {
    const startMs = options.requestStartMs ?? now().getTime();
    const requestedSec =
      typeof timeoutSecRaw === "number" && Number.isFinite(timeoutSecRaw)
        ? Math.max(1, Math.min(timeoutSecRaw, MAX_ASK_WAIT_SEC))
        : DEFAULT_ASK_WAIT_SEC;
    const deadlineMs = startMs + requestedSec * 1000;

    const posted = await doPostMessage(sender, threadId, bodyText, idempotencyKey);
    if (!posted.ok) return { status: posted.status, data: { error: posted.error } };

    const postedMsg = posted.data.message as { id: number };
    const requestId = posted.data.request_id as string;

    while (now().getTime() < deadlineMs) {
      const remainingMs = deadlineMs - now().getTime();
      if (remainingMs <= 0) break;
      const list = await repo.listMessages({
        threadId,
        sinceId: postedMsg.id,
        limit: 20,
        unackedOnly: false,
      });
      const reply = list.messages.find((m) => m.sender !== sender);
      if (reply) {
        return {
          status: 200,
          data: {
            request_id: requestId,
            sent: postedMsg,
            reply,
            replayed: posted.data.replayed,
          },
        };
      }
      const waitMs = Math.min(500, Math.max(0, deadlineMs - now().getTime()));
      if (waitMs <= 0) break;
      await sleep(waitMs);
    }

    // M3: return request_id on 202 so caller can correlate/retry safely
    return {
      status: 202,
      data: {
        status: "pending",
        request_id: requestId,
        sent: postedMsg,
        replayed: posted.data.replayed,
      },
    };
  }

  return async function handleRequest(request: Request): Promise<Response> {
    const url = new URL(request.url, config.PUBLIC_ORIGIN);
    const path = url.pathname;
    const method = request.method;

    // Health endpoint exposes write_mode for M5 peer-freeze verification
    if (method === "GET" && path === "/health") {
      return json({ ok: true, write_mode: config.WRITE_MODE ?? "writable" });
    }

    // R8 / M8: /v1/signal requires explicit MUSE_SIGNAL_AUTH_MODE ("token" default, fail-closed)
    if (method === "GET" && path === "/v1/signal") {
      if (!isSignalAuthorized(request, config)) {
        return json({ error: "unauthorized" }, 401);
      }
      const threadId = url.searchParams.get("thread_id") ?? "default";
      if (!isValidThreadId(threadId)) return json({ error: "invalid_thread_id" }, 400);
      const latest = await repo.getLatestMessage(threadId);
      if (config.SIGNAL_MINIMAL === "true") {
        return json({
          thread_id: threadId,
          latest_id: latest?.id ?? 0,
          has_message: Boolean(latest),
        });
      }
      return json({
        thread_id: threadId,
        latest_id: latest?.id ?? 0,
        latest_sender: latest?.sender ?? null,
        updated_at: latest?.created_at ?? null,
      });
    }

    // MCP endpoint (R5: GET -> 405 Allow: POST)
    if (path === "/mcp") {
      if (method === "GET") {
        return json({ error: "method_not_allowed" }, 405, { Allow: "POST" });
      }
      const sender = authenticateSender(request, config);
      if (!sender) return json({ error: "unauthorized" }, 401);
      return handleAwsMcpRequest(request, sender, {
        async postMessage(args) {
          const r = await doPostMessage(sender, args.thread_id ?? "", args.body ?? "", args.idempotency_key);
          if (!r.ok) throw new Error(r.error);
          return r.data;
        },
        async ask(args) {
          const r = await doAsk(sender, args.thread_id ?? "", args.body ?? "", args.timeout_sec, args.idempotency_key);
          if (r.status >= 400) throw new Error(String(r.data.error ?? "ask_failed"));
          return r.data;
        },
        async getMessages(args) {
          const tid = args.thread_id ?? "";
          if (!isValidThreadId(tid)) throw new Error("invalid_thread_id");
          const res = await repo.listMessages({
            threadId: tid,
            sinceId: Math.max(0, args.since_id ?? 0),
            limit: Math.max(1, Math.min(args.limit ?? 50, 200)),
            unackedOnly: Boolean(args.unacked_only),
          });
          return {
            thread: res.thread,
            messages: res.messages,
            next_cursor_id: res.nextCursorId,
            snapshot_max_id: res.snapshotMaxId,
          };
        },
        async ackMessages(args) {
          if (config.WRITE_MODE === "readonly") throw new Error("write_frozen");
          const tid = args.thread_id ?? "";
          if (!isValidThreadId(tid)) throw new Error("invalid_thread_id");
          if (typeof args.up_to_id !== "number" || !Number.isSafeInteger(args.up_to_id) || args.up_to_id < 1) {
            throw new Error("invalid_up_to_id");
          }
          const ack = await repo.ackMessages(tid, args.up_to_id, now().toISOString());
          return { ok: true, ...ack };
        },
        async listThreads(args) {
          const threads = await repo.listThreads(Math.max(1, Math.min(args.limit ?? 50, 200)));
          return { threads };
        },
      });
    }

    // Authenticated REST routes
    const sender = authenticateSender(request, config);
    if (!sender) return json({ error: "unauthorized" }, 401);

    if (method === "GET" && path === "/v1/threads") {
      const limit = Math.max(1, Math.min(Number(url.searchParams.get("limit") ?? 50) || 50, 200));
      return json({ threads: await repo.listThreads(limit) });
    }

    const threadMatch = /^\/v1\/threads\/([^/]+)$/.exec(path);
    if (method === "GET" && threadMatch) {
      const threadId = decodeURIComponent(threadMatch[1] ?? '');
      if (!isValidThreadId(threadId)) return json({ error: "invalid_thread_id" }, 400);
      const sinceId = Math.max(0, Number(url.searchParams.get("since_id") ?? 0) || 0);
      const limit = Math.max(1, Math.min(Number(url.searchParams.get("limit") ?? 50) || 50, 200));
      const unackedOnly = url.searchParams.get("unacked_only") === "true";
      const res = await repo.listMessages({ threadId, sinceId, limit, unackedOnly });
      return json({
        thread: res.thread,
        messages: res.messages,
        next_cursor_id: res.nextCursorId,
        snapshot_max_id: res.snapshotMaxId,
      });
    }

    if (method === "POST" && path === "/v1/messages") {
      const frozen = assertWritable(config);
      if (frozen) return frozen;
      let body: { thread_id?: string; body?: string; idempotency_key?: string };
      try {
        body = (await request.json()) as typeof body;
      } catch {
        return json({ error: "invalid_json" }, 400);
      }
      const key = request.headers.get("idempotency-key") ?? body.idempotency_key;
      const res = await doPostMessage(sender, body.thread_id ?? "", body.body ?? "", key);
      return res.ok ? json(res.data, res.status) : json({ error: res.error }, res.status);
    }

    if (method === "POST" && path === "/v1/ask") {
      const frozen = assertWritable(config);
      if (frozen) return frozen;
      let body: { thread_id?: string; body?: string; timeout_sec?: number; idempotency_key?: string };
      try {
        body = (await request.json()) as typeof body;
      } catch {
        return json({ error: "invalid_json" }, 400);
      }
      const key = request.headers.get("idempotency-key") ?? body.idempotency_key;
      const res = await doAsk(sender, body.thread_id ?? "", body.body ?? "", body.timeout_sec, key);
      return json(res.data, res.status);
    }

    const ackMatch = /^\/v1\/threads\/([^/]+)\/ack$/.exec(path);
    if (method === "POST" && ackMatch) {
      const frozen = assertWritable(config);
      if (frozen) return frozen;
      const threadId = decodeURIComponent(ackMatch[1] ?? '');
      if (!isValidThreadId(threadId)) return json({ error: "invalid_thread_id" }, 400);
      let body: { up_to_id?: number };
      try {
        body = (await request.json()) as typeof body;
      } catch {
        return json({ error: "invalid_json" }, 400);
      }
      if (typeof body.up_to_id !== "number" || !Number.isSafeInteger(body.up_to_id) || body.up_to_id < 1) {
        return json({ error: "invalid_up_to_id" }, 400);
      }
      const ack = await repo.ackMessages(threadId, body.up_to_id, now().toISOString());
      return json({ ok: true, ...ack });
    }

    return json({ error: "not_found" }, 404);
  };
}
