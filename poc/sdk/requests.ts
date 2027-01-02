import { createHash } from "node:crypto";
import { GetItemCommand, QueryCommand, TransactWriteItemsCommand, UpdateItemCommand,
  type AttributeValue, type TransactWriteItem } from "@aws-sdk/client-dynamodb";
import { sortKey } from "../message-query-plan";
import type { Post, Sender } from "../global-message-model";

const TableName = "MuseOffline";
const str = (S: string) => ({ S });
const num = (n: number) => ({ N: String(n) });
const key = (pk: string, sk = "state") => ({ pk: str(pk), sk: str(sk) });
const hash = (...s: string[]) => createHash("sha256").update(JSON.stringify(s)).digest("hex");
export const rateKey = (sender: Sender) => key("RATE#" + sender);
export const threadKey = (thread: string) => key("THREAD#" + thread);
const meta = key("GLOBAL");
export type Item = Record<string, AttributeValue>;
export type Rate = { version: number; times: number[]; floor?: number };
// Only cleanup may create this zero-revision row. A missing row has no floor or hits.
export function initialMarker(times: number[], floor?: number) {
  return floor !== undefined && Number.isSafeInteger(floor) && floor > 0 && times.length === 1 && times[0] === 0;
}
export const get = (Key = meta) => new GetItemCommand({ TableName, Key, ConsistentRead: true });
export const cursor = (who: Sender) => who === "muse" ? "ackMuse" : "ackGrok";

export function plan(p: Post, head: number, rate: Rate) {
  const id = head + 1, sk = sortKey(id);
  if (!p.key || !p.thread.trim() || !p.text.trim() || !Number.isSafeInteger(p.at)
    || !Number.isSafeInteger(id) || id < 1) throw Error("invalid post");
  const absent = rate.version === 0 && rate.floor === undefined && rate.times.length === 0;
  if (!Number.isSafeInteger(rate.version) || rate.version < 0 || rate.version > head ||
      (!rate.version && !absent && !initialMarker(rate.times, rate.floor)) ||
      !rate.times.every(Number.isSafeInteger)) throw Error("invalid rate");
  const replay = key("KEY#" + hash(p.sender, p.key));
  const fingerprint = hash(p.thread, p.text);
  // Snapshot the entire stored list before filtering, including a possible empty marker.
  const prior = Object.freeze([...rate.times]);
  const previous = rate.floor ?? 0;
  if (!Number.isSafeInteger(previous) || previous < 0 || p.at < previous ||
      (rate.version && !prior.length)) throw Error("invalid rate");
  const floor = Math.max(previous, p.at - 7_200_000);
  const times = prior.filter(t => t >= floor);
  const limited = times.filter(t => t > p.at - 60_000).length >= 5 ||
    times.filter(t => t > p.at - 3_600_000).length >= 30;
  const put = (Item: Item): TransactWriteItem => ({
    Put: { TableName, Item, ConditionExpression: "attribute_not_exists(pk)" },
  });
  const items: TransactWriteItem[] = [
    { Update: { TableName, Key: meta, UpdateExpression: "SET #h = :new",
      ConditionExpression: "#h = :old", ExpressionAttributeNames: { "#h": "head" },
      ExpressionAttributeValues: { ":old": num(head), ":new": num(id) } } },
    put({ ...key("MSG", sk), sender: str(p.sender), thread: str(p.thread), body: str(p.text), createdMs: num(p.at) }),
    { Put: { TableName, Item: { ...rateKey(p.sender), rev: num(id), rateFloor: num(floor), hits: { L: [...times, p.at].map(num) } },
      ...(absent ? { ConditionExpression: "attribute_not_exists(pk)" } :
        { ConditionExpression: "rev = :v AND hits = :old AND " +
            (rate.floor === undefined ? "attribute_not_exists(rateFloor)" : "rateFloor = :floor"),
          ExpressionAttributeValues: { ":v": num(rate.version), ":old": { L: prior.map(num) },
            ...(rate.floor !== undefined && { ":floor": num(previous) }) } }) } },
    { Update: { TableName, Key: threadKey(p.thread),
      UpdateExpression: "SET updatedMs = :now ADD hops :one",
      ConditionExpression: "attribute_not_exists(pk) OR hops < :max",
      ExpressionAttributeValues: { ":now": num(p.at), ":one": num(1), ":max": num(6) } } },
    put({ ...replay, id: num(id), fingerprint: str(fingerprint), createdMs: num(p.at),
      ...(p.sender === "grok" && { delivered: { BOOL: true } }) }),
  ];
  if (p.sender === "muse") items.push(put({ ...key("PENDING", sk), thread: str(p.thread),
    createdMs: num(p.at), replayKey: replay.pk }));
  const command = limited ? undefined : new TransactWriteItemsCommand({ TransactItems: items });
  return { id, replay, fingerprint, command, input: Object.freeze({ ...p }), rateVersion: rate.version, prior, priorFloor: rate.floor };
}

export function countPage(reader: Sender, prev: number, ceiling: number, cutoff: number, start?: Item) {
  return new QueryCommand({ TableName, ConsistentRead: true, Select: "COUNT", ExclusiveStartKey: start,
    KeyConditionExpression: "pk = :p AND sk BETWEEN :first AND :last",
    FilterExpression: "#sender = :other AND createdMs >= :cut",
    ExpressionAttributeNames: { "#sender": "sender" },
    ExpressionAttributeValues: { ":p": str("MSG"), ":first": str(sortKey(prev + 1)),
      ":last": str(sortKey(ceiling)), ":other": str(reader === "muse" ? "grok" : "muse"), ":cut": num(cutoff) },
  });
}

export function advance(reader: Sender, prev: number, ceiling: number, generation: number) {
  return new UpdateItemCommand({ TableName, Key: meta, UpdateExpression: "SET #ack = :next",
    ConditionExpression: "#ack = :prev AND #gen = :g AND #head >= :next AND #ack < :next",
    ExpressionAttributeNames: { "#ack": cursor(reader), "#gen": "cleanupGeneration", "#head": "head" },
    ExpressionAttributeValues: { ":prev": num(prev), ":g": num(generation), ":next": num(ceiling) },
  });
}

export { TableName, key, meta, num, str };
export type Notice = { id: number; createdMs: number; replay: string };
export function replayKey(item: Notice) {
  if (!Number.isSafeInteger(item.id) || item.id < 1 || !Number.isSafeInteger(item.createdMs) ||
      !/^KEY#[a-f0-9]{64}$/.test(item.replay)) throw Error("invalid notice");
  return key(item.replay);
}
