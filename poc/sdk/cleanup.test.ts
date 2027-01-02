import { expect, it } from "vitest";
import { day, GlobalModel } from "../global-message-model";
import { sweep, trimRate } from "./cleanup";
import { deliver } from "./delivery";
import { cancelled, offline } from "./fake-handler";
import { ack, post } from "./recovery";
import { num, plan } from "./requests";

const p = { sender: "muse" as const, thread: "t", key: "k", text: "synthetic", at: day };
const tx = plan(p, 0, { version: 0, times: [] });
const item = { id: 1, createdMs: day, replay: tx.replay.pk.S };
const expired = 31 * day + 1, stale = { __type: "ConditionalCheckFailedException" };
const saved = { Item: { id: num(1), fingerprint: { S: tx.fingerprint } } };
const done = { Item: { ...saved.Item, delivered: { BOOL: true } } };
const state = (cut: number) => ({ Item: { head: num(2), ackMuse: num(0),
  cutoffMs: num(cut), cleanupGeneration: num(cut ? 1 : 0) } });
const rate = (rev: number, ...times: number[]) => ({ Item: { rev: num(rev), hits: { L: times.map(num) } } });
const lost = new Error("lost");
const ok = async () => "confirmed" as const;

it.each([1, 0])("recounts %i remaining rows when cleanup invalidates ACK", async count => {
  const f = offline(state(0), { Count: 2 }, stale, state(day + 1), { Count: count }, {});
  expect(await ack(f.db, "muse", 99)).toBe(count);
  expect(f.calls[4]!.input).toMatchObject({ ConsistentRead: true, ExpressionAttributeValues: { ":cut": num(day + 1) } });
  expect(f.calls[5]!.input).toMatchObject({ ExpressionAttributeValues: { ":g": num(1), ":next": num(2) } });
});
it("keeps exactly 30 days then deletes the body and only a completed replay", async () => {
  const f = offline({}, {}, {}, {});
  await sweep(f.db, expired - 1, [item]);
  expect(f.operations()).toEqual(["UpdateItem"]);
  await sweep(f.db, expired, [item]);
  expect(f.calls[1]!.input).toMatchObject({ UpdateExpression: "SET cutoffMs = :c ADD cleanupGeneration :one",
    ConditionExpression: expect.stringContaining("cutoffMs < :c") });
  expect(f.calls[2]!.input).toMatchObject({ Key: { pk: { S: "MSG" } }, ConditionExpression: "createdMs < :c" });
  expect(f.calls[3]!.input).toMatchObject({ ConditionExpression: "createdMs < :c AND #id = :id AND delivered = :yes" });
});
it("retains the 2h boundary, retries a rate race and preserves rev on empty history", async () => {
  const now = day + 7_200_000;
  const f = offline(rate(2, day - 1, day), stale, rate(3, day - 1, day, now), {}, rate(3, day), {});
  await trimRate(f.db, "muse", now);
  expect(f.calls[3]!.input).toMatchObject({ ConditionExpression: "rev = :rev AND hits = :old AND (attribute_not_exists(rateFloor) OR rateFloor < :cut)",
    ExpressionAttributeValues: { ":rev": num(3), ":keep": { L: [num(day), num(now)] } } });
  await trimRate(f.db, "muse", now + 1);
  expect(f.calls[5]!.input).toMatchObject({ UpdateExpression: "SET hits = :keep, rateFloor = :cut",
    ExpressionAttributeValues: { ":keep": { L: [num(0)] } } });
  const cleared = (f.calls[5]!.input.ExpressionAttributeValues as Record<string, unknown>)[":keep"];
  const g = offline(cancelled([0]), {}, { Item: { rev: num(3), hits: cleared, rateFloor: num(day + 1) } }, { Item: { head: num(4) } }, {});
  expect(await post(g.db, plan({ ...p, at: now + 1 }, 3, { version: 3, times: [day] }))).toBe(5);
  expect(JSON.stringify(g.calls.at(-1)!.input)).toContain('"hits":{"L":[{"N":"' + (now + 1) + '"}]}');
});
it("protects pending replay across 31 and 90 days without retaining the body", async () => {
  const m = new GlobalModel();
  m.post(p);
  for (const now of [expired, 90 * day]) {
    const f = offline({}, {}, stale, saved, cancelled([4]), saved);
    await sweep(f.db, now, [item]);
    m.cleanup(now);
    expect(await post(f.db, plan({ ...p, at: now }, 1, { version: 0, times: [] }))).toBe(m.post({ ...p, at: now }));
    expect(f.calls[3]!.input).toMatchObject({ ConsistentRead: true, Key: tx.replay });
    expect(f.operations().filter(o => o === "TransactWriteItems")).toHaveLength(1);
    expect(m.read().pending.size).toBe(1);
    expect(m.read().rows).toHaveLength(0);
  }
});
it("does not dispatch a delivered notification again", async () => {
  const f = offline({}, {}, cancelled([0]), done);
  let sends = 0;
  for (const owner of ["a", "b"])
    expect(await deliver(f.db, item, owner, async () => { sends++; return "confirmed"; })).toBe("delivered");
  expect(sends).toBe(1);
  const after = offline(cancelled([4]), done);
  expect(await post(after.db, tx)).toBe(1);
  expect(after.operations()).toEqual(["TransactWriteItems", "GetItem"]);
  expect(f.calls[1]!.input).toMatchObject({ TransactItems: [
    { Delete: { ConditionExpression: "claimId = :owner AND replayKey = :key" } },
    { Update: { UpdateExpression: "SET delivered = :yes" } }] });
});
it("permits only the owner to confirm when another worker claims concurrently", async () => {
  const f = offline({}, cancelled([1]), saved, {});
  await deliver(f.db, item, "a", async () => {
    await expect(deliver(f.db, item, "b", ok)).rejects.toThrow("unknown");
    return "confirmed";
  });
  expect(f.calls[0]!.input).toMatchObject({ TransactItems: [
    { ConditionCheck: { ConditionExpression: "#id = :id AND attribute_not_exists(delivered)" } },
    { Update: { ConditionExpression: "replayKey = :key AND attribute_not_exists(claimId)" } }] });
});
it("reconciles a lost completion reply with a strong read", async () => {
  const f = offline({}, lost, done);
  expect(await deliver(f.db, item, "a", ok)).toBe("delivered");
  expect(f.calls[2]!.input).toMatchObject({ ConsistentRead: true, Key: tx.replay });
});
it("leaves an uncertain dispatch claimed and stops", async () => {
  const f = offline({}, cancelled([1]), saved);
  await expect(deliver(f.db, item, "a", async () => "unknown")).rejects.toThrow("unknown");
  await expect(deliver(f.db, item, "b", ok)).rejects.toThrow("unknown");
  expect(f.operations()).toEqual(["TransactWriteItems", "TransactWriteItems", "GetItem"]);
});
it("rejects late completion after key reuse", async () => {
  const f = offline({}, cancelled([1]), { Item: { ...done.Item, id: num(2) } });
  await expect(deliver(f.db, item, "old", ok)).rejects.toThrow("unknown");
  expect(f.calls[1]!.input).toMatchObject({ TransactItems: [expect.anything(), { Update: {
    ConditionExpression: "#id = :id AND attribute_not_exists(delivered)", ExpressionAttributeValues: { ":id": num(1) } } }] });
});
it("stops on a failed strong read before deleting or sending", async () => {
  const f = offline(stale, lost, lost, lost);
  await expect(sweep(f.db, expired, [item])).rejects.toThrow();
  await expect(deliver(f.db, item, "a", ok)).rejects.toThrow();
  expect(f.operations()).toEqual(["UpdateItem", "GetItem", "TransactWriteItems", "GetItem"]);
});
it("only resumes the same cutoff and refuses rollback", async () => {
  const f = offline(stale, state(day + 1), stale, {}, stale, {}, stale, state(day + 1));
  await sweep(f.db, expired, [item]);
  await expect(sweep(f.db, expired - 1, [item])).rejects.toThrow("unknown");
  expect(f.operations().filter(o => o === "DeleteItem")).toHaveLength(2);
  const raced = offline({}, {}, stale, done);
  await expect(sweep(raced.db, expired, [item])).rejects.toThrow("retry cleanup");
  const reused = offline({}, {}, stale, { Item: { ...done.Item, id: num(2) } });
  await sweep(reused.db, expired, [item]);
  expect(reused.operations()).toEqual(["UpdateItem", "DeleteItem", "DeleteItem", "GetItem"]);
});

const delayed = { ...p, at: day + 7_200_000 };
const cleaned = (floor: number, ...times: number[]) =>
  ({ Item: { ...rate(2, ...times).Item, rateFloor: num(floor) } });
it("replans a delayed post after cleanup at the same head and rev", async () => {
  const times = [day], pending = plan(delayed, 2, { version: 2, times });
  times.push(day + 100);
  const f = offline(cancelled([2]), {}, cleaned(day + 1, 0), state(0), {});
  expect(await post(f.db, pending)).toBe(3);
  expect(f.operations()).toEqual(["TransactWriteItems", "GetItem", "GetItem", "GetItem", "TransactWriteItems"]);
  for (const call of f.calls.slice(1, 4)) expect(call.input.ConsistentRead).toBe(true);
  const puts = [0, 4].map(i => (f.calls[i]!.input.TransactItems as { Put: unknown }[])[2]!.Put);
  expect(puts[0]).toMatchObject({ ConditionExpression: "rev = :v AND hits = :old AND attribute_not_exists(rateFloor)",
    ExpressionAttributeValues: { ":old": { L: [num(day)] } } });
  expect(puts[1]).toMatchObject({ ConditionExpression: "rev = :v AND hits = :old AND rateFloor = :floor",
    ExpressionAttributeValues: { ":floor": num(day + 1), ":old": { L: [num(0)] } },
    Item: { rateFloor: num(day + 1), hits: { L: [num(delayed.at)] } } });
});
it("retains the exact edge and follows another cleanup even with identical hits", async () => {
  const hit = day + 1, f = offline(cancelled([2]), {}, cleaned(hit, hit), state(0), {});
  expect(await post(f.db, plan(delayed, 2, { version: 2, times: [hit], floor: day }))).toBe(3);
  expect(JSON.stringify(f.calls[4]!.input)).toContain(JSON.stringify({ L: [num(hit), num(delayed.at)] }));
});
it("retains the empty marker across an unrelated head race", async () => {
  const f = offline(cancelled([0]), {}, cleaned(day, 0), { Item: { head: num(3) } }, {});
  expect(await post(f.db, plan(delayed, 2, { version: 2, times: [0], floor: day }))).toBe(4);
});
it.each([rate(2, 0), cleaned(day - 1, day), cleaned(day, day), cleaned(day + 1, day), cleaned(delayed.at + 1, 0)])
("stops on missing, stale, unchanged, inconsistent or future floor %#", async row => {
  const f = offline(cancelled([2]), {}, row, state(0));
  await expect(post(f.db, plan(delayed, 2, { version: 2, times: [day], floor: day }))).rejects.toThrow("unknown");
  expect(f.calls).toHaveLength(4);
});
it("does not roll back the cutoff on a delayed trim or rewrite equal boundaries", async () => {
  const f = offline(rate(2, day), stale, cleaned(day + 1, 0), cleaned(day, day));
  await trimRate(f.db, "muse", delayed.at);
  await trimRate(f.db, "muse", delayed.at);
  expect(f.operations()).toEqual(["GetItem", "UpdateItem", "GetItem", "GetItem"]);
  expect(f.calls[2]!.input.ConsistentRead).toBe(true);
});
it("caps repeated same-rev conflicts at three attempts", async () => {
  const f = offline(cancelled([2]), {}, cleaned(day + 1, 0), state(0),
    cancelled([2]), {}, cleaned(day + 2, 0), state(0), cancelled([2]), {});
  await expect(post(f.db, plan(delayed, 2, { version: 2, times: [day] }))).rejects.toThrow("retry exhausted");
  expect(f.operations().filter(op => op === "TransactWriteItems")).toHaveLength(3);
});

const zero = (floor: number, ...times: number[]) => ({
  Item: { ...rate(0, ...(times.length ? times : [0])).Item, rateFloor: num(floor) },
});
const emptyHead = { Item: { head: num(0) } };
const first = (sender: "muse" | "grok" = "muse") => plan({ ...p, sender }, 0, { version: 0, times: [] });
const initTime = day + 7_200_000;
const writes = (f: ReturnType<typeof offline>) => f.calls.filter(c => c.operation === "TransactWriteItems");

for (const sender of ["muse", "grok"] as const) {
  it.each([-1, 0, 1])(`checks ${sender} delayed first write at 2h plus %i ms`, async offset => {
    const pending = first(sender), floor = day + offset;
    const f = offline({}, {});
    await trimRate(f.db, sender, initTime + offset);
    expect(f.operations()).toEqual(["GetItem", "PutItem"]);
    expect(f.calls[0]!.input.ConsistentRead).toBe(true);
    expect(f.calls[1]!.input).toMatchObject({ ConditionExpression: "attribute_not_exists(pk)",
      Item: { pk: { S: "RATE#" + sender }, sk: { S: "state" }, ...zero(floor).Item } });
    const g = offline(cancelled([2], sender === "muse" ? 6 : 5), {}, { Item: f.calls[1]!.input.Item }, emptyHead, {});
    const result = post(g.db, pending);
    if (offset > 0) await expect(result).rejects.toThrow("unknown");
    else expect(await result).toBe(1);
    expect(g.operations().slice(0, 4)).toEqual(["TransactWriteItems", "GetItem", "GetItem", "GetItem"]);
    for (const c of g.calls.slice(1, 4)) expect(c.input.ConsistentRead).toBe(true);
    expect(writes(g)).toHaveLength(offset > 0 ? 1 : 2);
    const put = (n: number) => (g.calls[n]!.input.TransactItems as { Put: unknown }[])[2]!.Put;
    expect(put(0)).toMatchObject({ ConditionExpression: "attribute_not_exists(pk)" });
    if (offset <= 0) expect(put(4)).toMatchObject({
      ConditionExpression: "rev = :v AND hits = :old AND rateFloor = :floor",
      ExpressionAttributeValues: { ":v": num(0), ":old": { L: [num(0)] }, ":floor": num(floor) },
      Item: { rev: num(1), hits: { L: [num(day)] }, rateFloor: num(floor) },
    });
  });
  it.each([0, 1])(`trims a winning ${sender} first post without resetting its revision, offset %i`, async offset => {
    const pending = first(sender);
    const winner = pending.command!.input.TransactItems![2]!.Put!.Item;
    const f = offline({}, stale, { Item: winner }, {});
    await trimRate(f.db, sender, initTime + offset);
    expect(f.operations()).toEqual(["GetItem", "PutItem", "GetItem", "UpdateItem"]);
    expect(f.calls[2]!.input.ConsistentRead).toBe(true);
    expect(f.calls[3]!.input).toMatchObject({ ExpressionAttributeValues: {
      ":rev": num(1), ":cut": num(day + offset), ":keep": { L: [num(offset ? 0 : day)] },
    } });
  });
}
it.each([-1, 0, 1])("only advances a concurrent initialization at offset %i", async offset => {
  const f = offline({}, stale, zero(day + offset), {});
  await trimRate(f.db, "muse", initTime);
  expect(f.operations()).toEqual(["GetItem", "PutItem", "GetItem", ...(offset < 0 ? ["UpdateItem"] : [])]);
  if (offset < 0) expect(f.calls[3]!.input).toMatchObject({ ExpressionAttributeValues: {
    ":rev": num(0), ":cut": num(day), ":keep": { L: [num(0)] },
  } });
});
it("does not repeat initialization after a lost reply, failed read or vanished winner", async () => {
  for (const f of [offline({}, lost), offline({}, stale, lost), offline({}, stale, {})]) {
    await expect(trimRate(f.db, "muse", initTime)).rejects.toThrow("unknown");
    expect(f.operations().filter(op => op === "PutItem")).toHaveLength(1);
  }
});
it("ignores nonpositive cutoffs and disallows SDK retries on initialization", async () => {
  const f = offline();
  await trimRate(f.db, "muse", 7_200_000);
  f.db.config.maxAttempts = async () => 2;
  await expect(trimRate(f.db, "muse", initTime)).rejects.toThrow("disable SDK retries");
  expect(f.calls).toHaveLength(0);
});
it("stops at three cleanup writes including the conditional insert", async () => {
  const f = offline({}, stale, zero(day - 2), stale, zero(day - 1), stale);
  await expect(trimRate(f.db, "muse", initTime)).rejects.toThrow("retry exhausted");
  expect(f.operations()).toEqual(["GetItem", "PutItem", "GetItem", "UpdateItem", "GetItem", "UpdateItem"]);
});
it("does not reset the first post attempt budget on repeated floor races", async () => {
  const f = offline(cancelled([2]), {}, zero(day - 2), emptyHead, cancelled([2]), {}, zero(day - 1),
    emptyHead, cancelled([2]), {});
  await expect(post(f.db, first())).rejects.toThrow("retry exhausted");
  expect(writes(f)).toHaveLength(3);
});
it("does not resubmit after a lost first write or a lost marker read", async () => {
  for (const f of [offline(lost, {}), offline(cancelled([2]), {}, lost), offline(cancelled([2]), {}, zero(day), lost)]) {
    await expect(post(f.db, first())).rejects.toThrow("unknown");
    expect(writes(f)).toHaveLength(1);
  }
});
it("refuses marker rollback, disappearance and revision rollback", async () => {
  const pending = plan(p, 0, { version: 0, times: [0], floor: day });
  for (const row of [zero(day - 1), {}, zero(day)]) {
    const f = offline(cancelled([2]), {}, row, emptyHead);
    await expect(post(f.db, pending)).rejects.toThrow("unknown");
    expect(writes(f)).toHaveLength(1);
  }
  for (const f of [offline(zero(day - 1), stale, zero(day - 2)), offline(rate(1, day), stale, zero(day))]) {
    await expect(trimRate(f.db, "muse", initTime)).rejects.toThrow("unknown");
    expect(f.operations()).toHaveLength(3);
  }
});
it.each([rate(0, 0), zero(0), zero(day, day), zero(day, 0, 0)])("rejects invalid marker %#", async row => {
  const f = offline(row);
  await expect(trimRate(f.db, "muse", initTime)).rejects.toThrow("unknown");
  expect(f.operations()).toEqual(["GetItem"]);
  const g = offline(cancelled([2]), {}, row, emptyHead);
  await expect(post(g.db, first())).rejects.toThrow("unknown");
  expect(writes(g)).toHaveLength(1);
});
