import type { MuseConfig, MuseRepository, OutboxNotifier } from "./core/ports";
import { isObject, json, readJson, RelayError } from "./http";
import { ackMessages, listMessages, listOptions, postMessage } from "./relay";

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
  repo: MuseRepository,
  config: MuseConfig,
  now: () => Date,
  fetchImpl: typeof fetch,
  options: {
    publicOrigin: string;
    scheduleBackground?: (task: Promise<unknown>) => void;
    outboxNotifier?: OutboxNotifier;
  },
): Promise<Response> {
  const origin = request.headers.get("Origin");
  if (origin !== null && origin !== options.publicOrigin) {
    return json({ error: "forbidden_origin" }, 403);
  }
  const protocol = request.headers.get("MCP-Protocol-Version");
  if (protocol && !protocolVersions.includes(protocol)) {
    return json({ error: "unsupported_protocol_version" }, 400);
  }

  let input: unknown;
  try {
    input = await readJson(request);
  } catch (error) {
    if (error instanceof RelayError && error.status === 413) {
      return rpcError(null, -32600, "Payload too large", 413);
    }
    return rpcError(null, -32700, "Parse error", 400);
  }
  if (!isObject(input) || input.jsonrpc !== "2.0" || typeof input.method !== "string") {
    return rpcError(null, -32600, "Invalid Request", 400);
  }
  const { id, method, params } = input;
  if (id === undefined) return new Response(null, { status: 202 });
  if (typeof id !== "string" && typeof id !== "number") {
    return rpcError(null, -32600, "Invalid Request", 400);
  }
  if (params !== undefined && !isObject(params)) return rpcError(id, -32602, "Invalid params");

  const ok = (result: object) => json({ jsonrpc: "2.0", id, result });
  switch (method) {
    case "initialize": {
      const requested = params?.protocolVersion;
      const protocolVersion = typeof requested === "string" && protocolVersions.includes(requested)
        ? requested : protocolVersions[0];
      return ok({
        protocolVersion,
        capabilities: { tools: {} },
        serverInfo: { name: "muse-relay", version: "0.1.0" },
      });
    }
    case "ping":
      return ok({});
    case "tools/list":
      return ok({ tools });
    case "tools/call": {
      const name = params?.name;
      const args = params?.arguments ?? {};
      if (typeof name !== "string" || !isObject(args)) return rpcError(id, -32602, "Invalid params");
      try {
        switch (name) {
          case "send_to_muse":
            return ok(toolResult(await postMessage(repo, config, "grok", args, now(), {
              scheduleBackground: options.scheduleBackground,
              outboxNotifier: options.outboxNotifier,
              fetchImpl,
              nowFn: now,
            })));
          case "check_muse_messages": {
            const listed = await listMessages(repo, "grok", listOptions(args));
            return ok(toolResult({ messages: listed.messages }));
          }
          case "mark_read":
            return ok(toolResult(await ackMessages(repo, config, "grok", args)));
          default:
            return rpcError(id, -32601, "Unknown tool");
        }
      } catch (error) {
        if (error instanceof RelayError) return ok(toolResult(error.toJSON(), true));
        throw error;
      }
    }
    default:
      return rpcError(id, -32601, "Method not found");
  }
}
