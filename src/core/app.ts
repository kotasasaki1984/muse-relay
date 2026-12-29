import { relayRole, signalAuthorized } from "../auth";
import { json, readJson, RelayError } from "../http";
import { handleMcp } from "../mcp";
import { openapiDocument } from "../openapi";
import { ackMessages, listMessages, listOptions, MAX_ASK_TIMEOUT_MS, museSignal, postMessage, waitForReply } from "../relay";
import type { Sender } from "../types";
import type { MuseConfig, MuseRepository, OutboxNotifier } from "./ports";

export interface CoreAppOptions {
  now?: () => Date;
  fetchImpl?: typeof fetch;
  askTimeoutMs?: number;
  askPollIntervalMs?: number;
  /** Maximum request execution budget in ms (R4: leaves headroom below HTTP API 30s limit). */
  requestBudgetMs?: number;
}

export interface RequestRuntimeDeps {
  repo: MuseRepository;
  config: MuseConfig;
  scheduleBackground?: (task: Promise<unknown>) => void;
  outboxNotifier?: OutboxNotifier;
}

function authorize(request: Request, config: MuseConfig, required?: Sender): Sender {
  const role = relayRole(request.headers, config);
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

function resolvePublicOrigin(request: Request, config: MuseConfig): string {
  if (config.PUBLIC_ORIGIN && config.PUBLIC_ORIGIN.trim()) {
    return new URL(config.PUBLIC_ORIGIN.trim()).origin;
  }
  return new URL(request.url).origin;
}

export function createCoreApp(options: CoreAppOptions = {}) {
  const now = options.now ?? (() => new Date());
  const fetchImpl = options.fetchImpl ?? ((...args: Parameters<typeof fetch>) => fetch(...args));
  const askTimeoutMs = Math.min(MAX_ASK_TIMEOUT_MS, options.askTimeoutMs ?? MAX_ASK_TIMEOUT_MS);
  const askPollIntervalMs = options.askPollIntervalMs ?? 1_500;
  const requestBudgetMs = options.requestBudgetMs ?? 25_000;

  return {
    async handleRequest(request: Request, deps: RequestRuntimeDeps): Promise<Response> {
      const requestDeadlineMs = performance.now() + requestBudgetMs;
      const url = new URL(request.url);
      const publicOrigin = resolvePublicOrigin(request, deps.config);

      try {
        switch (url.pathname) {
          case "/health":
            return methodAllowed(request, "GET") ?? json({ ok: true });
          case "/openapi.json": {
            const invalidMethod = methodAllowed(request, "GET");
            if (invalidMethod) return invalidMethod;
            if (deps.config.OPENAPI_REQUIRE_AUTH === "true") authorize(request, deps.config, "muse");
            return json(openapiDocument(publicOrigin));
          }
          case "/v1/messages": {
            const invalidMethod = methodAllowed(request, "GET", "POST");
            if (invalidMethod) return invalidMethod;
            const sender = authorize(request, deps.config);
            if (request.method === "POST") {
              const input = await readJson(request);
              const posted = await postMessage(deps.repo, deps.config, sender, input, now(), {
                idempotencyKey: request.headers.get("Idempotency-Key") ?? undefined,
                scheduleBackground: deps.scheduleBackground,
                outboxNotifier: deps.outboxNotifier,
                fetchImpl,
                nowFn: now,
              });
              return json(posted, 201);
            }
            const query = url.searchParams;
            const listed = await listMessages(deps.repo, sender, listOptions({
              thread_id: query.get("thread_id") ?? undefined,
              since: queryInteger(query, "since"),
              unread_only: query.get("unread_only") === "1",
              limit: queryInteger(query, "limit"),
            }));
            return json({ messages: listed.messages }, 200, {
              "X-Snapshot-Max-Id": String(listed.snapshot_max_id),
            });
          }
          case "/v1/messages/ack": {
            const invalidMethod = methodAllowed(request, "POST");
            if (invalidMethod) return invalidMethod;
            const sender = authorize(request, deps.config);
            return json(await ackMessages(deps.repo, deps.config, sender, await readJson(request)));
          }
          case "/v1/signal": {
            const invalidMethod = methodAllowed(request, "GET");
            if (invalidMethod) return invalidMethod;
            if (!signalAuthorized(request.headers, deps.config)) {
              throw new RelayError(401, "unauthorized");
            }
            return json(await museSignal(deps.repo, deps.config));
          }
          case "/v1/ask": {
            const invalidMethod = methodAllowed(request, "POST");
            if (invalidMethod) return invalidMethod;
            authorize(request, deps.config, "muse");
            const input = await readJson(request);
            const posted = await postMessage(deps.repo, deps.config, "muse", input, now(), {
              idempotencyKey: request.headers.get("Idempotency-Key") ?? undefined,
              scheduleBackground: deps.scheduleBackground,
              outboxNotifier: deps.outboxNotifier,
              fetchImpl,
              nowFn: now,
            });
            const reply = await waitForReply(deps.repo, posted, askTimeoutMs, askPollIntervalMs, requestDeadlineMs - 2_000);
            if (!reply) return json({ thread_id: posted.thread_id, status: "pending" }, 202);
            return json({ thread_id: posted.thread_id, request_id: posted.id, reply, status: "replied" });
          }
          case "/mcp": {
            const invalidMethod = methodAllowed(request, "POST");
            if (invalidMethod) return invalidMethod;
            authorize(request, deps.config, "grok");
            return await handleMcp(request, deps.repo, deps.config, now, fetchImpl, {
              publicOrigin,
              scheduleBackground: deps.scheduleBackground,
              outboxNotifier: deps.outboxNotifier,
            });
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
  };
}
