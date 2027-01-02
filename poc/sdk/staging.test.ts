import { DeleteTableCommand, DescribeTableCommand, UpdateTableCommand } from "@aws-sdk/client-dynamodb";
import { expect, it, vi } from "vitest";
import { TransactWriteItemsCommand } from "@aws-sdk/client-dynamodb";
import { guard, type Session, type STS, type Wire } from "./staging-guard";
import { staging } from "./staging-runner";

const start = 1_700_000_000_000, account = "1".repeat(12);
const session = { stage: "Staging", region: "ap-northeast-1", token: "mock-session", expires: start + 900_000 };
const identity = { Account: account, Arn: "arn:aws:sts::" + account + ":assumed-role/MusePoCStaging/mock-run" };
const id = "12345678-aaaa-bbbb-cccc-aaaaaaaaaaaa";
type Obj = Record<string, unknown>;
function fixture(fault = "") {
  const ops: string[] = [], bodies: Obj[] = [];
  let now = start, table: Obj = {}, tags: { Value: string }[] = [], principal: Session | undefined;
  const sts: STS = async s => {
    if (principal) expect(s).toBe(principal);
    principal = s;
    ops.push("STS");
    if (fault === "sts") throw Error("redacted");
    if (fault === "role") return { ...identity, Arn: identity.Arn + "x" };
    return fault === "account" || (fault === "changed" && ops.length > 1) ? { ...identity, Account: "0" } : identity;
  };
  const wire: Wire = async (s, op, body) => {
    expect(Object.isFrozen(s) && s === principal).toBe(true);
    ops.push(op);
    bodies.push(body);
    if (op === "CreateTable") {
      if (fault === "lost") throw Error("unknown");
      if (fault === "collision") return { __type: "ResourceInUseException" };
      tags = body.Tags as typeof tags;
      table = { TableId: id, DeletionProtectionEnabled: body.DeletionProtectionEnabled, TableName: body.TableName, TableStatus: "ACTIVE", CreationDateTime: start / 1000,
        TableArn: "arn:aws:dynamodb:ap-northeast-1:" + account + ":table/" + body.TableName };
      if (fault === "old") table.CreationDateTime = start / 1000 - 1;
      return { TableDescription: { ...table, TableStatus: "CREATING" } };
    }
    const closing = ops.filter(x => x === "STS").length > 1;
    if (op === "DescribeTable") {
      if (closing && fault === "unprotected") table.DeletionProtectionEnabled = false;
      if (fault === "pending" && ops.includes("TransactWriteItems")) table.TableStatus = "DELETING";
      if (fault === "slow") table.TableStatus = "CREATING";
      if (closing && fault.startsWith("Table")) table[fault] = "different";
      if (closing && fault === "time") table.CreationDateTime = start / 1000 + 1;
      return { Table: table };
    }
    if (op === "ListTagsOfResource") return { Tags: (closing && fault === "tags") || fault === "unowned" ? [] : tags,
      ...(fault === "pages" && { NextToken: "incomplete" }) };
    if (op === "PutItem") {
      if (fault === "init") return { __type: "ConditionalCheckFailedException" };
      if (fault === "deadline") now += 540_000;
      if (fault === "rollback") now--;
    }
    if (op === "TransactWriteItems" && fault === "uncertain") throw Error("lost");
    if (op === "GetItem") return fault === "missing" ? {} : { Item: { head: { N: "1" },
      probeRun: { S: fault === "wrongRun" ? "different" : tags[1]!.Value } } };
    if (op === "DeleteTable") throw Error("forbidden");
    return {};
  };
  return { ops, bodies, wire, sts, run: (s = session) => staging(s, sts, wire, () => now) };
}
it("scopes initialization, a synthetic transaction and strong read to a unique verified table", async () => {
  const f = fixture(), r = await f.run();
  expect(r.TableName).toMatch(/^muse-poc-stg-/);
  expect(r.TableName).not.toBe((await fixture().run()).TableName);
  expect(f.ops).toEqual(["STS", "CreateTable", "DescribeTable", "ListTagsOfResource", "PutItem",
    "STS", "DescribeTable", "ListTagsOfResource", "TransactWriteItems", "STS", "DescribeTable", "ListTagsOfResource", "GetItem"]);
  expect(r.report).toMatchObject({ status: "success", owner: { id, ms: start }, run: expect.any(String) });
  expect(f.bodies[0]).toMatchObject({ DeletionProtectionEnabled: true, Tags: [{ Key: "purpose" }, { Value: r.report.run }] });
  expect(f.bodies[0]).toMatchObject({ BillingMode: "PAY_PER_REQUEST", TableName: r.TableName });
  expect(f.bodies[3]).toMatchObject({ ConditionExpression: "attribute_not_exists(pk)",
    Item: { pk: { S: "GLOBAL" }, head: { N: "0" }, ackGrok: { N: "0" }, ackMuse: { N: "0" },
      cutoffMs: { N: "0" }, cleanupGeneration: { N: "0" } } });
  expect(JSON.stringify(f.bodies[6]).split(r.TableName)).toHaveLength(6);
  expect(JSON.stringify(f.bodies[6])).toContain("AND probeRun = :run");
  expect(JSON.stringify(f.bodies[6])).toContain(r.report.run);
  expect(f.bodies[9]).toMatchObject({ ConsistentRead: true, TableName: r.TableName });
});
it.each([{ stage: "Prod" }, { region: "us-east-1" }, { token: "" }, { expires: start },
  { expires: start + 3_600_001 }, { endpoint: "override" }])("blocks session override %#", async change => {
  const f = fixture();
  await expect(f.run({ ...session, ...change })).rejects.toThrow("invalid session");
  expect(f.ops).toEqual([]);
});
it.each(["role", "account", "sts"])("refuses %s before any DB call", async fault => {
  const f = fixture(fault);
  await expect(f.run()).rejects.toMatchObject({ report: { stage: "STS", status: fault === "sts" ? "unknown" : "blocked" } });
  expect(f.ops).toEqual(["STS"]);
});
it.each(["old", "lost", "collision", "unowned", "slow", "pages"])("never adopts %s", async fault => {
  const f = fixture(fault);
  await expect(f.run()).rejects.toMatchObject({ report: { status: fault === "lost" ? "unknown" : "blocked" } });
  expect(f.ops.filter(op => op === "CreateTable")).toHaveLength(1);
  expect(f.ops.length).toBeLessThanOrEqual(5);
  expect(f.ops).not.toContain("PutItem");
  expect(f.ops).not.toContain("DeleteTable");
});
it.each(["TableId", "TableArn", "TableName", "tags", "time", "changed", "rollback", "unprotected"])
("blocks deletion after %s changes", async fault => {
  const f = fixture(fault);
  await expect(f.run()).rejects.toMatchObject({ report: { owner: { id }, status: fault === "rollback" ? "unknown" : "blocked" } });
  expect(f.ops).not.toContain("TransactWriteItems");
  expect(f.ops).not.toContain("DeleteTable");
});
it.each(["init", "uncertain", "missing", "deadline", "pending", "wrongRun"])("bounds failure on %s", async fault => {
  const f = fixture(fault);
  const status = ["uncertain", "deadline"].includes(fault) ? "unknown" : "blocked";
  await expect(f.run()).rejects.toMatchObject({ report: { status, owner: { id } } });
  expect(f.ops).not.toContain("DeleteTable");
  expect(f.ops.filter(op => op === "TransactWriteItems")).toHaveLength(["deadline", "init"].includes(fault) ? 0 : 1);
  if (fault === "pending") expect(f.ops).not.toContain("GetItem");
  expect(f.ops.length).toBeLessThanOrEqual(16);
});
it("blocks a mixed-target transaction before the transport", async () => {
  const f = fixture(), name = "muse-poc-stg-" + id;
  const g = guard(session, f.sts, f.wire, () => start, name);
  await g.identify();
  const TransactItems = Array.from({ length: 5 }, (_, i) => ({ Put: { TableName: i ? name : "other", Item: {} } }));
  await expect(g.db.send(new TransactWriteItemsCommand({ TransactItems }))).rejects.toThrow("wrong table");
  expect(f.ops).toEqual(["STS"]);
  g.db.destroy();
});

it("reserves five requests for closing and blocks call seventeen", async () => {
  const f = fixture(), TableName = "muse-poc-stg-" + id;
  const g = guard(session, f.sts, f.wire, () => start, TableName);
  const read = () => g.db.send(new DescribeTableCommand({ TableName }));
  await g.identify();
  for (let i = 0; i < 10; i++) await read();
  await expect(read()).rejects.toThrow("budget");
  expect(f.ops).toHaveLength(11);
  await g.identify(true);
  for (let i = 0; i < 4; i++) await read();
  await expect(read()).rejects.toThrow("budget");
  expect(f.ops).toHaveLength(16);
  g.db.destroy();
});
it("times out a stalled STS call at five seconds before DB access", async () => {
  vi.useFakeTimers();
  try {
    const f = fixture();
    const run = staging(session, () => new Promise(() => {}), f.wire, () => start);
    const check = expect(run).rejects.toMatchObject({ report: { status: "unknown", reason: "timeout" } });
    await vi.advanceTimersByTimeAsync(5000);
    await check;
    expect(f.ops).toEqual([]);
  } finally { vi.useRealTimers(); }
});

it.each(["CreateTable", "DescribeTable", "ListTagsOfResource", "PutItem", "TransactWriteItems", "GetItem"])
("records a lost %s response without further work", async stage => {
  const f = fixture();
  const run = staging(session, f.sts, async (...args) => {
    const value = await f.wire(...args);
    if (args[1] === stage) throw Error("sensitive transport detail");
    return value;
  }, () => start);
  const err = await run.catch(e => e);
  expect(err.report).toMatchObject({ stage, status: "unknown", reason: "transport", run: expect.any(String) });
  expect(err.report.owner?.id).toBe(stage === "CreateTable" ? undefined : id);
  expect(JSON.stringify(err)).not.toMatch(/sensitive|mock-session/);
  expect(f.ops.at(-1)).toBe(stage);
  expect(f.ops).not.toContain("DeleteTable");
  expect(f.ops.filter(x => x === "TransactWriteItems").length).toBeLessThanOrEqual(1);
});
it.each(["timeout", "cancelled"])("signals %s during posting and ignores late completion", async reason => {
  vi.useFakeTimers();
  try {
    const f = fixture(), stop = new AbortController();
    let signal: AbortSignal | undefined, finish!: () => void;
    const run = staging(session, f.sts, async (...args) => {
      const result = await f.wire(...args);
      if (args[1] === "TransactWriteItems") {
        signal = args[3];
        await new Promise<void>(resolve => { finish = resolve; });
      }
      return result;
    }, () => start, stop.signal);
    const check = expect(run).rejects.toMatchObject({ report: { stage: "TransactWriteItems", status: "unknown", reason } });
    await vi.advanceTimersByTimeAsync(0);
    if (reason === "cancelled") stop.abort();
    else await vi.advanceTimersByTimeAsync(5000);
    await check;
    expect(signal?.aborted).toBe(true);
    finish();
    await vi.advanceTimersByTimeAsync(1);
    expect(f.ops.at(-1)).toBe("TransactWriteItems");
    expect(f.ops.filter(x => x === "TransactWriteItems")).toHaveLength(1);
  } finally { vi.useRealTimers(); }
});

it("refuses deletion and protection changes even after identity verification", async () => {
  const f = fixture(), TableName = "muse-poc-stg-" + id;
  const g = guard(session, f.sts, f.wire, () => start, TableName);
  for (const closing of [false, true]) {
    await g.identify(closing);
    await expect(g.db.send(new DeleteTableCommand({ TableName }))).rejects.toThrow("wrong table");
    await expect(g.db.send(new UpdateTableCommand({ TableName, DeletionProtectionEnabled: false }))).rejects.toThrow("wrong table");
  }
  expect(f.ops).toEqual(["STS", "STS"]);
  g.db.destroy();
});
it.each([false, true])("bounds creation polling, stop=%s", async abort => {
  vi.useFakeTimers();
  try {
    const f = fixture("slow"), stop = new AbortController();
    const run = staging(session, f.sts, f.wire, () => start, stop.signal);
    const check = expect(run).rejects.toMatchObject({ report: { reason: abort ? "cancelled" : "inactive" } });
    await vi.advanceTimersByTimeAsync(249);
    expect(f.ops.filter(op => op === "DescribeTable")).toHaveLength(1);
    if (abort) stop.abort();
    await vi.advanceTimersByTimeAsync(251);
    await check;
    expect(f.ops.filter(op => op === "DescribeTable")).toHaveLength(abort ? 1 : 3);
    expect(f.ops.at(-1)).toBe("DescribeTable");
  } finally { vi.useRealTimers(); }
});
it("does not contact STS if already cancelled", async () => {
  const f = fixture(), stop = new AbortController();
  stop.abort();
  await expect(staging(session, f.sts, f.wire, () => start, stop.signal))
    .rejects.toMatchObject({ report: { reason: "cancelled", lastConfirmed: "none" } });
  expect(f.ops).toEqual([]);
});

it.each([2, 3])("stops after losing identity check %i and preserves prior success", async n => {
  const f = fixture();
  const run = staging(session, async (...args) => {
    const res = await f.sts(...args);
    if (f.ops.filter(x => x === "STS").length === n) throw Error("lost");
    return res;
  }, f.wire, () => start);
  await expect(run).rejects.toMatchObject({ report: { stage: "STS", status: "unknown", owner: { id },
    lastConfirmed: n === 2 ? "initialized" : "posted" } });
  expect(f.ops.at(-1)).toBe("STS");
  expect(f.ops.filter(x => x === "TransactWriteItems")).toHaveLength(n - 2);
});
