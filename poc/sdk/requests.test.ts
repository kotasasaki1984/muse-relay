import { expect, it } from "vitest";
import { cancelled, offline } from "./fake-handler";
import { plan } from "./requests";
import { ack, post } from "./recovery";

const message = { sender: "muse" as const, thread: "room", at: 9_000_000, key: "k", text: "synthetic" };
const rate = { version: 1, times: [0, 1_800_000, 8_940_000] };
const tx = () => plan(message, 3, rate);
const n = (v: number) => ({ N: String(v) });
const state = (head = 3, prev = 0, gen = 0) => ({ Item: {
  head: n(head), ackMuse: n(prev), ackGrok: n(prev), cleanupGeneration: n(gen), cutoffMs: n(gen * 100),
} });
const stale = { __type: "ConditionalCheckFailedException" };
const lost = new Error("response lost");

it("serializes six distinct atomic actions and protects dedup and pending from TTL", async () => {
  const f = offline({});
  expect(await post(f.db, tx())).toBe(4);
  expect(f.operations()).toEqual(["TransactWriteItems"]);
  type Fields = Record<string, { S?: string }>;
  type Action = { Put: { Item: Fields; ConditionExpression: string }; Update: { Key: Fields; ExpressionAttributeValues: Fields } };
  const items = f.calls[0]!.input.TransactItems as Action[];
  expect(items).toHaveLength(6);
  expect(items[0]!.Update).toMatchObject({ ConditionExpression: "#h = :old",
    ExpressionAttributeValues: { ":old": n(3), ":new": n(4) } });
  expect(items[1]!.Put.Item).toMatchObject({ body: { S: "synthetic" }, sk: { S: "0000000000000004" } });
  expect(items[2]!.Put).toMatchObject({ ConditionExpression: "rev = :v AND hits = :old AND attribute_not_exists(rateFloor)",
    ExpressionAttributeValues: { ":old": { L: rate.times.map(n) } },
    Item: { hits: { L: [n(1_800_000), n(8_940_000), n(9_000_000)] } } });
  expect(items[3]!.Update.ExpressionAttributeValues[":max"]).toEqual(n(6));
  expect(items[4]!.Put.Item.fingerprint?.S).toBe(tx().fingerprint);
  expect(items[5]!.Put.Item.replayKey).toEqual(tx().replay.pk);
  for (const i of [1, 4, 5]) expect(items[i]!.Put.ConditionExpression).toBe("attribute_not_exists(pk)");
  expect(Object.keys(items[4]!.Put.Item).sort()).toEqual(["createdMs", "fingerprint", "id", "pk", "sk"]);
  expect(Object.keys(items[5]!.Put.Item).sort()).toEqual(["createdMs", "pk", "replayKey", "sk", "thread"]);
  const keys = items.map(x => x.Update?.Key ?? x.Put.Item).map(k => [k.pk?.S, k.sk?.S].join("/"));
  expect(new Set(keys).size).toBe(6);
});
it("omits notifications for grok and guards first rate creation", async () => {
  const f = offline({});
  await post(f.db, plan({ ...message, sender: "grok" }, 0, { version: 0, times: [] }));
  expect(f.calls[0]!.input.TransactItems).toHaveLength(5);
  expect(f.calls[0]!.input.TransactItems).toMatchObject([{}, {}, { Put: {
    ConditionExpression: "attribute_not_exists(pk)" } }, {}, {}]);
});
it("resolves existing keys even at the rolling minute and hour limits", async () => {
  for (const [count, age] of [[5, 60_000], [30, 3_600_000]] as const) {
    const build = (d: number) => plan(message, 40, { version: 2, times: Array(count).fill(message.at - d) });
    const f = offline({}, { Item: { id: n(2), fingerprint: { S: tx().fingerprint } } }, {});
    await expect(post(f.db, build(age - 1))).rejects.toThrow("rate limit");
    expect(await post(f.db, build(age - 1))).toBe(2);
    expect(await post(f.db, build(age))).toBe(41);
    expect(f.operations()).toEqual(["GetItem", "GetItem", "TransactWriteItems"]);
  }
});
it("resolves a lost response from the exact sender/key with a strong read", async () => {
  const f = offline(lost, { Item: { id: n(2), fingerprint: { S: tx().fingerprint } } });
  expect(await post(f.db, tx())).toBe(2);
  expect(f.operations()).toEqual(["TransactWriteItems", "GetItem"]);
  expect(f.calls[1]!.input).toMatchObject({ Key: tx().replay, ConsistentRead: true });
});
it.each([{}, lost, { Item: { id: n(4) } }])("stops if recovery cannot confirm the post %#", async reply => {
  const f = offline(lost, reply);
  await expect(post(f.db, tx())).rejects.toThrow("unknown");
  expect(f.operations()).toEqual(["TransactWriteItems", "GetItem"]);
});
it("rejects conflicting content after a cancelled transaction", async () => {
  const f = offline({ __type: "TransactionCanceledException" }, { Item: { id: n(1), fingerprint: { S: "other" } } });
  await expect(post(f.db, tx())).rejects.toThrow("conflict");
});
it("continues empty pages, recounts after cleanup and freezes the original ceiling", async () => {
  const key = { pk: { S: "MSG" }, sk: { S: "0000000000000001" } };
  const f = offline(state(), { Count: 0, LastEvaluatedKey: key }, { Count: 2 }, stale,
    state(5, 1, 1), { Count: 1 }, {});
  expect(await ack(f.db, "muse", 999)).toBe(1);
  expect(f.operations()).toEqual(["GetItem", "Query", "Query", "UpdateItem", "GetItem", "Query", "UpdateItem"]);
  for (const i of [0, 1, 2, 4, 5]) expect(f.calls[i]!.input.ConsistentRead).toBe(true);
  expect(f.calls[2]!.input.ExclusiveStartKey).toEqual(key);
  expect(f.calls[5]!.input.ExpressionAttributeValues).toMatchObject({ ":other": { S: "grok" },
    ":first": { S: "0000000000000002" }, ":last": { S: "0000000000000003" }, ":cut": n(100) });
  expect(f.calls[6]!.input).toMatchObject({ ExpressionAttributeNames: { "#ack": "ackMuse" },
    ExpressionAttributeValues: { ":prev": n(1), ":next": n(3), ":g": n(1) } });
  expect(f.calls[6]!.input.ConditionExpression).toContain("#gen = :g");
});
it("does not infer an ACK count from another writer's cursor after a lost reply", async () => {
  const f = offline(state(), { Count: 1 }, lost, state(3, 3));
  await expect(ack(f.db, "grok", 3)).rejects.toThrow("unknown");
  expect(f.operations()).toEqual(["GetItem", "Query", "UpdateItem", "GetItem"]);
});
it("bounds stale ACK retries and skips a repeated ACK", async () => {
  const f = offline(state(), ...Array(3).fill([{ Count: 1 }, stale, state()]).flat());
  await expect(ack(f.db, "muse", 2)).rejects.toThrow("retry exhausted");
  expect(f.operations().filter(x => x === "UpdateItem")).toHaveLength(3);
  const other = offline(state(4, 3));
  expect(await ack(other.db, "muse", 3)).toBe(0);
  expect(other.operations()).toEqual(["GetItem"]);
});
it("stops at repeated continuation keys without sending an ACK", async () => {
  const page = { Count: 0, LastEvaluatedKey: { pk: { S: "MSG" }, sk: { S: "0000000000000001" } } };
  const f = offline(state(), page, page);
  await expect(ack(f.db, "muse", 3)).rejects.toThrow("unknown");
  expect(f.operations()).toEqual(["GetItem", "Query", "Query"]);
});
it("rejects missing counts and never advances on a failed page", async () => {
  for (const response of [{}, lost, { Count: 4 }]) {
    const f = offline(state(), response);
    await expect(ack(f.db, "grok", 3)).rejects.toThrow();
    expect(f.operations()).toEqual(["GetItem", "Query"]);
  }
});

const fresh = (rev: number, count = 1) => ({
  Item: { rev: n(rev), hits: { L: Array.from({ length: count }, () => n(message.at)) } },
});
const unchanged = { Item: { rev: n(1), hits: { L: rate.times.map(n) } } };
const original = { Item: { id: n(2), fingerprint: { S: tx().fingerprint } } };
const writes = (f: ReturnType<typeof offline>) => f.calls.filter(c => c.operation === "TransactWriteItems");

it("replans a displaced ID with fresh sender quota, preserving the original request", async () => {
  const input = { ...message }, first = plan(input, 3, rate);
  input.text = "changed";
  const f = offline(cancelled([0, 1, 2, 5]), {}, fresh(4), state(5), {});
  expect(await post(f.db, first)).toBe(6);
  expect(f.operations()).toEqual(["TransactWriteItems", "GetItem", "GetItem", "GetItem", "TransactWriteItems"]);
  for (const [i, pk] of [first.replay.pk.S, "RATE#muse", "GLOBAL"].entries())
    expect(f.calls[i + 1]!.input).toMatchObject({ ConsistentRead: true, Key: { pk: { S: pk } } });
  const items = f.calls[4]!.input.TransactItems as unknown[];
  expect(items[0]).toMatchObject({ Update: { ExpressionAttributeValues: { ":old": n(5), ":new": n(6) } } });
  expect(items[1]).toMatchObject({ Put: { Item: { body: { S: message.text }, sk: { S: "0000000000000006" } } } });
  expect(items[2]).toMatchObject({ Put: { ExpressionAttributeValues: { ":v": n(4) },
    Item: { rev: n(6), hits: { L: [n(message.at), n(message.at)] } } } });
  expect(items[4]).toMatchObject({ Put: { Item: { ...first.replay, id: n(6), fingerprint: { S: first.fingerprint } } } });
  expect(items[5]).toMatchObject({ Put: { Item: { sk: { S: "0000000000000006" } } } });
});
it("handles a five-action HEAD race without a prior rate row", async () => {
  const f = offline(cancelled([0], 5), {}, {}, state(1), {});
  expect(await post(f.db, plan({ ...message, sender: "grok" }, 0, { version: 0, times: [] }))).toBe(2);
  expect(f.calls[2]!.input).toMatchObject({ Key: { pk: { S: "RATE#grok" } }, ConsistentRead: true });
  expect(writes(f)[1]!.input.TransactItems).toHaveLength(5);
});
it("rejects the seventh hop only after confirming the thread and checking replay", async () => {
  const f = offline(cancelled([3]), {}, { Item: { hops: n(6) } });
  await expect(post(f.db, tx())).rejects.toThrow("max_hops_exceeded");
  expect(f.calls[2]!.input).toMatchObject({ Key: { pk: { S: "THREAD#room" } }, ConsistentRead: true });
  expect(writes(f)).toHaveLength(1);
  const g = offline(cancelled([0, 3, 4]), original);
  expect(await post(g.db, tx())).toBe(2);
  expect(g.operations()).toEqual(["TransactWriteItems", "GetItem"]);
});
it("rechecks replay when the winner fills the last rate slot", async () => {
  for (const found of [false, true]) {
    const f = offline(cancelled([2]), {}, fresh(6, 5), state(6), found ? original : {});
    if (found) expect(await post(f.db, tx())).toBe(2);
    else await expect(post(f.db, tx())).rejects.toThrow("rate limit");
    expect(writes(f)).toHaveLength(1);
  }
});
it("counts the first write in the three-attempt limit and reconciles even on the last failure", async () => {
  for (const found of [false, true]) {
    const f = offline(cancelled([0]), {}, unchanged, state(4), cancelled([0]), {}, unchanged, state(5),
      cancelled([0]), found ? original : {});
    if (found) expect(await post(f.db, tx())).toBe(2);
    else await expect(post(f.db, tx())).rejects.toThrow("retry exhausted");
    expect(writes(f)).toHaveLength(3);
    expect(f.calls).toHaveLength(10);
  }
});
it("stops after an uncertain second write even if replay is absent", async () => {
  const f = offline(cancelled([0]), {}, unchanged, state(4), lost, {});
  await expect(post(f.db, tx())).rejects.toThrow("unknown");
  expect(writes(f)).toHaveLength(2);
  expect(f.calls).toHaveLength(6);
});
it("never replans incomplete, mixed or unrelated cancellations", async () => {
  const mixed = cancelled([0]);
  mixed.CancellationReasons[1]!.Code = "TransactionConflict";
  for (const error of [mixed, cancelled([]), cancelled([0], 5), cancelled([1]), cancelled([0, 4]),
    { __type: "TransactionCanceledException" }, { __type: "ValidationException" }]) {
    const f = offline(error, {});
    await expect(post(f.db, tx())).rejects.toThrow("unknown");
    expect(f.operations()).toEqual(["TransactWriteItems", "GetItem"]);
  }
});
it("fails closed on inconsistent or unavailable strong reads", async () => {
  for (const f of [offline(cancelled([3]), {}, { Item: { hops: n(5) } }),
    offline(cancelled([0]), {}, lost), offline(cancelled([0]), {}, {}),
    offline(cancelled([2]), {}, fresh(1)), offline(cancelled([0]), {}, fresh(4), state(3)),
    offline(cancelled([0]), {}, fresh(7), state(5)), offline(cancelled([0]), {}, fresh(4, 0))]) {
    await expect(post(f.db, tx())).rejects.toThrow("unknown");
    expect(writes(f)).toHaveLength(1);
  }
});
it("requires one SDK attempt per transaction", async () => {
  const f = offline({});
  f.db.config.maxAttempts = async () => 2;
  await expect(post(f.db, tx())).rejects.toThrow("disable SDK retries");
  expect(f.calls).toHaveLength(0);
});
