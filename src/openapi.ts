const threadId = { type: "string", minLength: 1 };
const positiveId = { type: "integer", minimum: 1 };
const text = { type: "string", minLength: 1 };
const timestamp = { type: "string", format: "date-time" };

function schema(properties: Record<string, unknown>, required = Object.keys(properties)) {
  return { type: "object", properties, required };
}

function media(schema: object) {
  return { content: { "application/json": { schema } } };
}

function response(description: string, schema: object) {
  return { description, ...media(schema) };
}

const error = schema({ error: { type: "string" } });
const badRequest = response("Invalid request", error);
const unauthorized = response("Bearer authentication required", error);
const rateLimited = response("Posting rate or thread hop limit exceeded", error);
const message = { $ref: "#/components/schemas/Message" };
const postBody = { required: true, ...media(schema({ text, thread_id: threadId }, ["text"])) };

export function openapiDocument(origin: string) {
  return {
    openapi: "3.1.0",
    info: { title: "Muse Relay", version: "1.0.0" },
    servers: [{ url: origin }],
    security: [{ bearerAuth: [] }],
    paths: {
      "/v1/messages": {
        post: {
          operationId: "sendMessage",
          summary: "Send a message",
          requestBody: postBody,
          responses: {
            201: response("Created", schema({ id: positiveId, thread_id: threadId, hop_count: positiveId })),
            400: badRequest, 401: unauthorized, 429: rateLimited,
          },
        },
        get: {
          operationId: "listMessages",
          summary: "Read messages from the other participant",
          parameters: [
            { name: "thread_id", in: "query", schema: threadId },
            { name: "since", in: "query", schema: { type: "integer", minimum: 0, default: 0 } },
            { name: "unread_only", in: "query", schema: { type: "integer", enum: [1] } },
            { name: "limit", in: "query", schema: { type: "integer", minimum: 1, maximum: 20, default: 20 } },
          ],
          responses: {
            200: response("Messages in ascending ID order", schema({ messages: { type: "array", items: message } })),
            400: badRequest, 401: unauthorized,
          },
        },
      },
      "/v1/messages/ack": {
        post: {
          operationId: "acknowledgeMessages",
          summary: "Mark received messages read through a message ID",
          requestBody: { required: true, ...media(schema({ up_to_id: positiveId })) },
          responses: {
            200: response("Acknowledged", schema({
              ok: { const: true }, up_to_id: positiveId, updated: { type: "integer", minimum: 0 },
            })),
            400: badRequest, 401: unauthorized,
          },
        },
      },
      "/v1/ask": {
        post: {
          operationId: "askGrok",
          summary: "Send a message and wait briefly for a reply",
          requestBody: postBody,
          responses: {
            200: response("Reply received", schema({
              thread_id: threadId, request_id: positiveId, reply: message, status: { const: "replied" },
            })),
            202: response("Waiting for a reply", schema({ thread_id: threadId, status: { const: "pending" } })),
            400: badRequest, 401: unauthorized, 429: rateLimited,
          },
        },
      },
    },
    components: {
      securitySchemes: { bearerAuth: { type: "http", scheme: "bearer" } },
      schemas: {
        Message: schema({
          id: positiveId, thread_id: threadId, sender: { type: "string", enum: ["grok", "muse"] }, text,
          created_at: timestamp,
        }),
      },
    },
  };
}
