import { TransactWriteItemsCommand, type DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { TableName, get, key, num, replayKey, str, type Notice } from "./requests";
import { sortKey } from "../message-query-plan";

export async function deliver(db: DynamoDBClient, item: Notice, owner: string,
  confirm: () => Promise<"confirmed" | "unknown">) {
  if (!owner || await db.config.maxAttempts() !== 1) throw Error("invalid delivery");
  const replay = replayKey(item), pending = key("PENDING", sortKey(item.id));
  const values = { ":owner": str(owner), ":key": replay.pk };
  const status = async () => {
    const row = (await db.send(get(replay)).catch(() => { throw Error("unknown"); })).Item;
    if (row?.id?.N === String(item.id) && row.delivered?.BOOL === true) return "delivered" as const;
    throw Error("unknown");
  };
  try {
    await db.send(new TransactWriteItemsCommand({ TransactItems: [
      { ConditionCheck: { TableName, Key: replay, ConditionExpression: "#id = :id AND attribute_not_exists(delivered)",
        ExpressionAttributeNames: { "#id": "id" }, ExpressionAttributeValues: { ":id": num(item.id) } } },
      { Update: { TableName, Key: pending, UpdateExpression: "SET claimId = :owner",
        ConditionExpression: "replayKey = :key AND attribute_not_exists(claimId)",
        ExpressionAttributeValues: values } },
    ] }));
  } catch { return status(); }

  // Never reclaim a notice whose external result is uncertain.
  try { if (await confirm() !== "confirmed") throw Error(); } catch { throw Error("unknown"); }
  try {
    await db.send(new TransactWriteItemsCommand({ TransactItems: [
      { Delete: { TableName, Key: pending, ConditionExpression: "claimId = :owner AND replayKey = :key",
        ExpressionAttributeValues: values } },
      { Update: { TableName, Key: replay, UpdateExpression: "SET delivered = :yes",
        ConditionExpression: "#id = :id AND attribute_not_exists(delivered)",
        ExpressionAttributeNames: { "#id": "id" },
        ExpressionAttributeValues: { ":id": num(item.id), ":yes": { BOOL: true } } } },
    ] }));
    return "delivered";
  } catch { return status(); }
}
