import { ConditionalCheckFailedException, DeleteItemCommand, PutItemCommand, UpdateItemCommand, type DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { TableName, get, initialMarker, key, meta, num, rateKey, replayKey, type Notice } from "./requests";
import { sortKey } from "../message-query-plan";
import { day, type Sender } from "../global-message-model";

export async function sweep(db: DynamoDBClient, now: number, candidates: Notice[]) {
  const cutoff = now - 30 * day;
  if (!Number.isSafeInteger(now) || now < 0) throw Error("invalid time");
  if (cutoff <= 0) return;
  candidates.forEach(replayKey);
  try {
    await db.send(new UpdateItemCommand({ TableName, Key: meta,
      UpdateExpression: "SET cutoffMs = :c ADD cleanupGeneration :one",
      ConditionExpression: "cutoffMs < :c AND attribute_exists(cleanupGeneration)",
      ExpressionAttributeValues: { ":c": num(cutoff), ":one": num(1) } }));
  } catch {
    const saved = (await db.send(get())).Item;
    if (saved?.cutoffMs?.N !== String(cutoff) || !/^\d+$/.test(saved.cleanupGeneration?.N ?? "")) throw Error("unknown");
  }
  for (const item of candidates) {
    const replay = replayKey(item);
    if (item.createdMs >= cutoff) continue;
    await remove(db, key("MSG", sortKey(item.id)), cutoff);
    await remove(db, replay, cutoff, item.id);
  }
}

async function remove(db: DynamoDBClient, Key: ReturnType<typeof key>, cutoff: number, id?: number) {
  try {
    await db.send(new DeleteItemCommand({ TableName, Key,
      ConditionExpression: "createdMs < :c" + (id ? " AND #id = :id AND delivered = :yes" : ""),
      ...(id && { ExpressionAttributeNames: { "#id": "id" } }),
      ExpressionAttributeValues: { ":c": num(cutoff), ...(id && { ":id": num(id), ":yes": { BOOL: true } }) } }));
  } catch (error) {
    const row = (await db.send(get(Key))).Item;
    if (!row) return;
    if (!(error instanceof ConditionalCheckFailedException) || !id) throw Error("unknown");
    if (row.id?.N === String(id) && row.delivered?.BOOL) throw Error("retry cleanup");
  }
}

export async function trimRate(db: DynamoDBClient, sender: Sender, now: number) {
  const Key = rateKey(sender), cutoff = now - 7_200_000;
  if (!Number.isSafeInteger(now) || now < 0) throw Error("invalid time");
  if (cutoff <= 0) return;
  if (await db.config.maxAttempts() !== 1) throw Error("disable SDK retries");
  let minRev = 0, minFloor = 0;
  for (let attempt = 0; attempt < 3; attempt++) {
    const row = (await db.send(get(Key)).catch(() => { throw Error("unknown"); })).Item;
    if (!row) {
      // A conditional failure implies a winning row. Never recreate a vanished winner.
      if (attempt) throw Error("unknown");
      try {
        await db.send(new PutItemCommand({ TableName, ConditionExpression: "attribute_not_exists(pk)",
          Item: { ...Key, rev: num(0), hits: { L: [num(0)] }, rateFloor: num(cutoff) } }));
        return;
      } catch (error) {
        if (!(error instanceof ConditionalCheckFailedException)) throw Error("unknown");
        continue;
      }
    }
    const hits = row.hits?.L;
    if (!hits?.length || !row.rev?.N || !/^\d+$/.test(row.rev.N) ||
        !Number.isSafeInteger(+row.rev.N) || +row.rev.N < minRev ||
        !hits.every(h => /^\d+$/.test(h.N ?? "") && Number.isSafeInteger(Number(h.N))))
      throw Error("unknown");
    const prior = row.rateFloor?.N;
    if (row.rateFloor && (!prior || !/^\d+$/.test(prior) || !Number.isSafeInteger(+prior))) throw Error("unknown");
    if ((minFloor && (!prior || +prior < minFloor)) ||
        (+row.rev.N === 0 && !initialMarker(hits.map(h => Number(h.N)), Number(prior)))) throw Error("unknown");
    minRev = +row.rev.N;
    minFloor = Number(prior ?? 0);
    if (minFloor >= cutoff) return;
    // Past epoch + 2h, zero is outside both windows and keeps the version readable by recovery.ts.
    const keep = hits.filter(h => Number(h.N) >= cutoff);
    try {
      await db.send(new UpdateItemCommand({ TableName, Key, UpdateExpression: "SET hits = :keep, rateFloor = :cut",
        ConditionExpression: "rev = :rev AND hits = :old AND (attribute_not_exists(rateFloor) OR rateFloor < :cut)",
        ExpressionAttributeValues: { ":cut": num(cutoff), ":rev": row.rev, ":old": { L: hits }, ":keep": { L: keep.length ? keep : [num(0)] } } }));
      return;
    } catch (error) {
      if (!(error instanceof ConditionalCheckFailedException)) throw Error("unknown");
    }
  }
  throw Error("retry exhausted");
}
