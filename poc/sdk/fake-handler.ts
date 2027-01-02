import { DynamoDBClient } from "@aws-sdk/client-dynamodb";

type Reply = Record<string, unknown> | Error;
type WireRequest = Parameters<DynamoDBClient["config"]["requestHandler"]["handle"]>[0];
export function cancelled(slots: number[], size = 6) {
  const CancellationReasons = Array.from({ length: size }, (_, index) => ({
    Code: slots.includes(index) ? "ConditionalCheckFailed" : "None",
  }));
  return { __type: "TransactionCanceledException", CancellationReasons };
}

export function offline(...replies: Reply[]) {
  const calls: { operation: string; input: Record<string, unknown> }[] = [];
  const db = new DynamoDBClient({
    region: "us-east-1", endpoint: "https://offline.invalid", maxAttempts: 1,
    credentials: { accessKeyId: "dummy", secretAccessKey: "dummy" },
    requestHandler: {
      async handle(req: WireRequest) {
        if (req.hostname !== "offline.invalid" || req.method !== "POST") throw Error("unexpected destination");
        const operation = req.headers["x-amz-target"]?.split(".").at(-1);
        if (!operation) throw Error("missing target");
        const body = typeof req.body === "string" ? req.body : new TextDecoder().decode(req.body);
        calls.push({ operation, input: JSON.parse(body) });
        const reply = replies.shift();
        if (!reply) throw Error("unscripted request");
        if (reply instanceof Error) throw reply;
        return { response: {
          statusCode: reply.__type ? 400 : 200,
          headers: { "content-type": "application/x-amz-json-1.0" },
          body: Buffer.from(JSON.stringify(reply)),
        } };
      },
    },
  });
  return { db, calls, operations: () => calls.map(c => c.operation) };
}
