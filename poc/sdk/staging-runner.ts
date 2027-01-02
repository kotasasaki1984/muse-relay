import { randomUUID } from "node:crypto";
import { GetItemCommand, PutItemCommand } from "@aws-sdk/client-dynamodb";
import { guard, type Session, type STS, type Wire } from "./staging-guard";
import { create } from "./staging-table";
import { meta, num, plan, TableName as logical } from "./requests";

// Closed synthetic scenario. No caller-selected table, data, endpoint, or credential provider.
export async function staging(session: Session, sts: STS, mock: Wire, clock: () => number, stop?: AbortSignal) {
  const TableName = "muse-poc-stg-" + randomUUID();
  const run = randomUUID(), target = { TableName, run, purpose: "muse-contract" };
  let g: ReturnType<typeof guard>;
  try { g = guard(session, sts, mock, clock, TableName, stop); }
  catch {
    throw Object.assign(Error("invalid session"), { report: { ...target, stage: "start",
      lastConfirmed: "none", status: "blocked", reason: "preflight" } });
  }
  const report = (status: string) => ({ ...target, status, ...g.trace });
  try {
    await g.identify();
    const verify = await create(g, TableName, run);
    await g.db.send(new PutItemCommand({ TableName, ConditionExpression: "attribute_not_exists(pk)",
      Item: { ...meta, probeRun: { S: run }, head: num(0), ackMuse: num(0), ackGrok: num(0), cleanupGeneration: num(0), cutoffMs: num(0) } }));
    g.trace.lastConfirmed = "initialized";
    await verify(false);
    const tx = plan({ sender: "grok", thread: "probe", text: "synthetic", key: "once", at: g.now() },
      0, { version: 0, times: [] }).command!;
    for (const action of tx.input.TransactItems!) {
      const op = action.Put ?? action.Update;
      if (!op || op.TableName !== logical) throw Error("unexpected target");
      op.TableName = TableName;
    }
    const head = tx.input.TransactItems![0]!.Update!;
    head.ConditionExpression += " AND probeRun = :run";
    head.ExpressionAttributeValues![":run"] = { S: run };
    await g.db.send(tx);
    g.trace.lastConfirmed = "posted";
    await verify(true);
    const row = (await g.db.send(new GetItemCommand({ TableName, Key: meta, ConsistentRead: true }))).Item;
    if (row?.head?.N !== "1" || row.probeRun?.S !== run) throw Error("readback");
    g.trace.lastConfirmed = "readback";
    return { TableName, head: 1, report: report("success") };
  } catch (error) {
    const known = ["identity", "creation", "ownership", "create status", "inactive", "tags", "readback", "budget",
      "ResourceInUseException", "ConditionalCheckFailedException", "AccessDeniedException"];
    const detail = error instanceof Error ? (error.name === "Error" ? error.message : error.name) : "";
    const status = !g.trace.reason && known.includes(detail) ? "blocked" : "unknown";
    g.trace.reason ||= status === "blocked" ? detail : "unconfirmed";
    throw Object.assign(Error(status + " " + g.trace.stage), { report: report(status) });
  } finally { g.db.destroy(); }
}
