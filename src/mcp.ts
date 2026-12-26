import { isObject, json, readJson, RelayError } from "./http";
import { ackMessages, listMessages, listOptions, postMessage } from "./relay";
import type { Env } from "./types";

const protocolVersions = ["2025-11-25", "2025-06-18", "2025-03-26"];

const thread_id = { type: "string", minLength: 1 };
const up_to_id = { type: "integer", minimum: 1 };
const tools = [
  {
    name: "send_to_muse",
    description: "Send a message to Muse, optionally in an existing thread.",
    inputSchema: {
      type: "object",
      properties: { text: { type: "string", minLength: 1 }, thread_id },
      required: ["text"],
    },
  },
  {
    name: "check_muse_messages",
    description: "List messages sent by Muse in ascending message ID order.",
    inputSchema: {
      type: "object",
      properties: {
        since: { type: "integer", minimum: 0, default: 0 },
        unread_only: { type: "boolean", default: false },
        thread_id,
        limit: { type: "integer", default: 20 },
      },
    },
  },
  {
    name: "mark_read",
    description: "Mark Muse messages read through the given ID.",
    inputSchema: { type: "object", properties: { up_to_id }, required: ["up_to_id"] },
  },
];

function rpcError(id: unknown, code: number, message: string, status = 200) {
  return json({ jsonrpc: "2.0", id, error: { code, message } }, status);
}

function toolResult(data: object, isError = false) {
  return {
    content: [{ type: "text", text: JSON.stringify(data) }],
    structuredContent: data,
    isError,
  };
}

export async function handleMcp(
  request: Request,
  env: Env,
  ctx: Pick<ExecutionContext, "waitUntil">,
  now: () => Date,
  fetchImpl: typeof fetch,
): Promise<Response> {
  const origin = request.headers.get("Origin");
  if (origin !== null && origin !== new URL(request.url).origin) {
    return rpcError(null, -32600, "Origin forbidden", 403);
  }
  const protocol = request.headers.get("MCP-Protocol-Version");
  if (protocol && !protocolVersions.includes(protocol)) {
    return rpcError(null, -32600, "Unsupported protocol version", 400);
  }

  let input: unknown;
  try {
    input = await readJson(request);
  } catch {
    return rpcError(null, -32700, "Parse error", 400);
  }

  if (!isObject(input) || input.jsonrpc !== "2.0" || typeof input.method !== "string" ||
      (input.id !== undefined && typeof input.id !== "string" && !Number.isSafeInteger(input.id))) {
    return rpcError(null, -32600, "Invalid Request", 400);
  }
  const { id, method, params } = input;
  if (id === undefined) return new Response(null, { status: 202 });
  if (params !== undefined && !isObject(params)) return rpcError(id, -32602, "Invalid params");
  const result = (data: object) => json({ jsonrpc: "2.0", id, result: data });

  switch (method) {
    case "initialize": {
      const requested = params?.protocolVersion;
      const protocolVersion = typeof requested === "string" && protocolVersions.includes(requested)
        ? requested
        : protocolVersions[0];
      return result({ protocolVersion, capabilities: { tools: {} }, serverInfo: { name: "muse-relay", version: "0.1.0" } });
    }
    case "ping":
      return result({});
    case "tools/list":
      return result({ tools });
    case "tools/call": {
      const name = params?.name;
      const args = params?.arguments === undefined ? {} : params.arguments;
      if (!isObject(args)) return rpcError(id, -32602, "Invalid tool arguments");
      try {
        switch (name) {
          case "send_to_muse":
            return result(toolResult(await postMessage(env, ctx, "grok", args, now(), fetchImpl)));
          case "check_muse_messages":
            return result(toolResult(await listMessages(env.DB, "grok", listOptions(args))));
          case "mark_read":
            return result(toolResult(await ackMessages(env.DB, "grok", args)));
          default:
            return rpcError(id, -32602, "Unknown tool");
        }
      } catch (error) {
        if (error instanceof RelayError) return result(toolResult(error.toJSON(), true));
        console.error(JSON.stringify({ event: "mcp_operation_failed", sender: "grok" }));
        return rpcError(id, -32603, "Internal error");
      }
    }
    default:
      return rpcError(id, -32601, "Method not found");
  }
}
