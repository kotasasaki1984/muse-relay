import { relayRole } from "./auth";
import { json, readJson, RelayError } from "./http";
import { handleMcp } from "./mcp";
import { openapiDocument } from "./openapi";
import { ackMessages, cleanup, listMessages, listOptions, museSignal, postMessage, waitForReply } from "./relay";
import type { AppOptions, Env, Sender } from "./types";

export type { AppOptions, Env } from "./types";

function authorize(request: Request, env: Env, required?: Sender): Sender {
  const role = relayRole(request.headers, env);
  if (!role || (required && role !== required)) throw new RelayError(401, "unauthorized");
  return role;
}

function methodAllowed(request: Request, ...allowed: string[]) {
  if (!allowed.includes(request.method)) {
    return new Response(JSON.stringify({ error: "method_not_allowed" }), {
      status: 405,
      headers: { Allow: allowed.join(", "), "Content-Type": "application/json", "Cache-Control": "no-store" },
    });
  }
}

function queryInteger(query: URLSearchParams, name: string): number | undefined {
  const value = query.get(name);
  if (value === null) return undefined;
  if (!/^-?\d+$/.test(value)) throw new RelayError(400, `invalid_${name}`);
  return Number(value);
}

export function createApp(options: AppOptions = {}) {
  const now = options.now ?? (() => new Date());
  const fetchImpl = options.fetchImpl ?? ((...args: Parameters<typeof fetch>) => fetch(...args));
  const askTimeoutMs = options.askTimeoutMs ?? 25_000;
  const askPollIntervalMs = options.askPollIntervalMs ?? 1_500;

  return {
    async fetch(request: Request, env: Env, ctx: Pick<ExecutionContext, "waitUntil">): Promise<Response> {
      const url = new URL(request.url);
      try {
        switch (url.pathname) {
          case "/health":
            return methodAllowed(request, "GET") ?? json({ ok: true });
          case "/openapi.json": {
            const invalidMethod = methodAllowed(request, "GET");
            if (invalidMethod) return invalidMethod;
            if (env.OPENAPI_REQUIRE_AUTH === "true") authorize(request, env, "muse");
            return json(openapiDocument(url.origin));
          }
          case "/v1/messages": {
            const invalidMethod = methodAllowed(request, "GET", "POST");
            if (invalidMethod) return invalidMethod;
            const sender = authorize(request, env);
            if (request.method === "POST") {
              const input = await readJson(request);
              return json(await postMessage(env, ctx, sender, input, now(), fetchImpl), 201);
            }
            const query = url.searchParams;
            return json(await listMessages(env.DB, sender, listOptions({
              thread_id: query.get("thread_id") ?? undefined,
              since: queryInteger(query, "since"),
              unread_only: query.get("unread_only") === "1",
              limit: queryInteger(query, "limit"),
            })));
          }
          case "/v1/messages/ack": {
            const invalidMethod = methodAllowed(request, "POST");
            if (invalidMethod) return invalidMethod;
            const sender = authorize(request, env);
            return json(await ackMessages(env.DB, sender, await readJson(request)));
          }
          case "/v1/signal": {
            const invalidMethod = methodAllowed(request, "GET");
            if (invalidMethod) return invalidMethod;
            return json(await museSignal(env.DB));
          }
          case "/v1/ask": {
            const invalidMethod = methodAllowed(request, "POST");
            if (invalidMethod) return invalidMethod;
            authorize(request, env, "muse");
            const input = await readJson(request);
            const posted = await postMessage(env, ctx, "muse", input, now(), fetchImpl);
            const reply = await waitForReply(env.DB, posted, askTimeoutMs, askPollIntervalMs);
            if (!reply) return json({ thread_id: posted.thread_id, status: "pending" }, 202);
            return json({ thread_id: posted.thread_id, request_id: posted.id, reply, status: "replied" });
          }
          case "/mcp": {
            const invalidMethod = methodAllowed(request, "POST");
            if (invalidMethod) return invalidMethod;
            authorize(request, env, "grok");
            return await handleMcp(request, env, ctx, now, fetchImpl);
          }
          default:
            return json({ error: "not_found" }, 404);
        }
      } catch (error) {
        if (error instanceof RelayError) return json(error.toJSON(), error.status);
        console.error(JSON.stringify({ event: "request_failed" }));
        return json({ error: "internal_error" }, 500);
      }
    },

    async scheduled(_controller: ScheduledController, env: Env, ctx: Pick<ExecutionContext, "waitUntil">) {
      const task = cleanup(env.DB, now());
      ctx.waitUntil(task);
      await task;
    },
  };
}

export default createApp() satisfies ExportedHandler<Env>;
