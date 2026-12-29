import type { Sender } from "./ports";

export interface McpToolHandlers {
  postMessage: (args: { thread_id?: string; body?: string; idempotency_key?: string }) => Promise<unknown>;
  ask: (args: { thread_id?: string; body?: string; timeout_sec?: number; idempotency_key?: string }) => Promise<unknown>;
  getMessages: (args: { thread_id?: string; since_id?: number; limit?: number; unacked_only?: boolean }) => Promise<unknown>;
  ackMessages: (args: { thread_id?: string; up_to_id?: number }) => Promise<unknown>;
  listThreads: (args: { limit?: number }) => Promise<unknown>;
}

const TOOLS = [
  {
    name: "post_message",
    description: "Post a message to a thread",
    inputSchema: {
      type: "object",
      properties: {
        thread_id: { type: "string" },
        body: { type: "string" },
        idempotency_key: { type: "string" },
      },
      required: ["thread_id", "body"],
    },
  },
  {
    name: "ask",
    description: "Post a message and wait up to 20s for a reply",
    inputSchema: {
      type: "object",
      properties: {
        thread_id: { type: "string" },
        body: { type: "string" },
        timeout_sec: { type: "number" },
        idempotency_key: { type: "string" },
      },
      required: ["thread_id", "body"],
    },
  },
  {
    name: "get_messages",
    description: "List messages in a thread",
    inputSchema: {
      type: "object",
      properties: {
        thread_id: { type: "string" },
        since_id: { type: "number" },
        limit: { type: "number" },
        unacked_only: { type: "boolean" },
      },
      required: ["thread_id"],
    },
  },
  {
    name: "ack_messages",
    description: "Acknowledge messages up to an ID",
    inputSchema: {
      type: "object",
      properties: {
        thread_id: { type: "string" },
        up_to_id: { type: "number" },
      },
      required: ["thread_id", "up_to_id"],
    },
  },
  {
    name: "list_threads",
    description: "List recent threads",
    inputSchema: {
      type: "object",
      properties: { limit: { type: "number" } },
    },
  },
];

function jsonRpcResult(id: unknown, result: unknown): Response {
  return new Response(JSON.stringify({ jsonrpc: "2.0", id, result }), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}

function jsonRpcError(id: unknown, code: number, message: string, status = 200): Response {
  return new Response(JSON.stringify({ jsonrpc: "2.0", id: id ?? null, error: { code, message } }), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

export async function handleAwsMcpRequest(
  request: Request,
  _sender: Sender,
  handlers: McpToolHandlers,
): Promise<Response> {
  if (request.method === "GET") {
    return new Response(JSON.stringify({ error: "method_not_allowed" }), {
      status: 405,
      headers: { "Content-Type": "application/json", Allow: "POST" },
    });
  }
  if (request.method !== "POST") {
    return new Response(JSON.stringify({ error: "method_not_allowed" }), {
      status: 405,
      headers: { "Content-Type": "application/json", Allow: "POST" },
    });
  }

  let body: { jsonrpc?: string; id?: unknown; method?: string; params?: Record<string, unknown> };
  try {
    body = (await request.json()) as typeof body;
  } catch {
    return jsonRpcError(null, -32700, "Parse error", 400);
  }

  const isNotification = body.id === undefined;
  const method = body.method;

  if (method === "initialize") {
    return jsonRpcResult(body.id, {
      protocolVersion: "2025-03-26",
      capabilities: { tools: {} },
      serverInfo: { name: "muse-relay-aws", version: "1.0.0" },
    });
  }

  if (method === "notifications/initialized" || isNotification) {
    return new Response(null, { status: 202 });
  }

  if (method === "tools/list") {
    return jsonRpcResult(body.id, { tools: TOOLS });
  }

  if (method === "tools/call") {
    const params = body.params ?? {};
    const name = String(params.name ?? "");
    const args = (params.arguments ?? {}) as Record<string, unknown>;
    try {
      let data: unknown;
      if (name === "post_message") {
        data = await handlers.postMessage({
          thread_id: typeof args.thread_id === "string" ? args.thread_id : undefined,
          body: typeof args.body === "string" ? args.body : undefined,
          idempotency_key: typeof args.idempotency_key === "string" ? args.idempotency_key : undefined,
        });
      } else if (name === "ask") {
        data = await handlers.ask({
          thread_id: typeof args.thread_id === "string" ? args.thread_id : undefined,
          body: typeof args.body === "string" ? args.body : undefined,
          timeout_sec: typeof args.timeout_sec === "number" ? args.timeout_sec : undefined,
          idempotency_key: typeof args.idempotency_key === "string" ? args.idempotency_key : undefined,
        });
      } else if (name === "get_messages") {
        data = await handlers.getMessages({
          thread_id: typeof args.thread_id === "string" ? args.thread_id : undefined,
          since_id: typeof args.since_id === "number" ? args.since_id : undefined,
          limit: typeof args.limit === "number" ? args.limit : undefined,
          unacked_only: typeof args.unacked_only === "boolean" ? args.unacked_only : undefined,
        });
      } else if (name === "ack_messages") {
        data = await handlers.ackMessages({
          thread_id: typeof args.thread_id === "string" ? args.thread_id : undefined,
          up_to_id: typeof args.up_to_id === "number" ? args.up_to_id : undefined,
        });
      } else if (name === "list_threads") {
        data = await handlers.listThreads({
          limit: typeof args.limit === "number" ? args.limit : undefined,
        });
      } else {
        return jsonRpcError(body.id, -32601, `Unknown tool: ${name}`);
      }
      return jsonRpcResult(body.id, {
        content: [{ type: "text", text: JSON.stringify(data) }],
      });
    } catch (err) {
      const msg = err instanceof Error ? err.message : "tool_error";
      return jsonRpcResult(body.id, {
        content: [{ type: "text", text: JSON.stringify({ error: msg }) }],
        isError: true,
      });
    }
  }

  return jsonRpcError(body.id, -32601, `Method not found: ${String(method)}`);
}
