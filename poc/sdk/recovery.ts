import { ConditionalCheckFailedException, TransactionCanceledException, type DynamoDBClient } from "@aws-sdk/client-dynamodb";
import type { Sender } from "../global-message-model";
import { advance, countPage, cursor, get, initialMarker, plan, rateKey, threadKey, type Item } from "./requests";

function integer(row: Item | undefined, field: string) {
  const raw = row?.[field]?.N;
  if (!raw || !/^\d+$/.test(raw) || !Number.isSafeInteger(+raw)) throw Error("unknown");
  return +raw;
}
async function strong(db: DynamoDBClient, request: ReturnType<typeof get>) {
  try { return (await db.send(request)).Item; } catch { throw Error("unknown"); }
}

type Plan = ReturnType<typeof plan>;

// Match the transaction's ordered slots. Partial or mixed failure reports are inconclusive.
function conditions(error: unknown, tx: Plan) {
  if (!(error instanceof TransactionCanceledException)) throw Error("unknown");
  const reasons = error.CancellationReasons;
  if (!reasons || reasons.length !== tx.command?.input.TransactItems?.length ||
      reasons.some(r => r?.Code !== "None" && r?.Code !== "ConditionalCheckFailed")) throw Error("unknown");
  const failed = (slot: number) => reasons[slot]?.Code === "ConditionalCheckFailed";
  if (failed(4)) throw Error("unknown"); // Replay condition failed but its record is gone.
  if (!failed(0) && (failed(1) || failed(5))) throw Error("unknown");
  if (!failed(0) && !failed(2) && !failed(3)) throw Error("unknown");
  return { head: failed(0), rate: failed(2), thread: failed(3) };
}

async function refresh(db: DynamoDBClient, tx: Plan, failed: ReturnType<typeof conditions>) {
  if (failed.thread) {
    const row = await strong(db, get(threadKey(tx.input.thread)));
    if (integer(row, "hops") === 6) throw Error("max_hops_exceeded");
    throw Error("unknown");
  }
  // Read the rate first. Both its rev and the global head are checked again on write.
  const row = await strong(db, get(rateKey(tx.input.sender)));
  const version = row ? integer(row, "rev") : 0;
  if ((row && !row.hits?.L?.length) || version < tx.rateVersion) throw Error("unknown");
  const times = (row?.hits?.L ?? []).map(hit => integer({ hit }, "hit"));
  const head = integer(await strong(db, get()), "head");
  const floor = row?.rateFloor ? integer(row, "rateFloor") : undefined;
  if (row && version === 0 && !initialMarker(times, floor)) throw Error("unknown");
  if (head < tx.id - 1 || head < version || (failed.head && head < tx.id) ||
      (tx.priorFloor !== undefined && (floor === undefined || floor < tx.priorFloor)) ||
      (floor ?? 0) > tx.input.at) throw Error("unknown");
  if (version === tx.rateVersion) {
    // Only cleanup can advance the floor without a new post or a new HEAD.
    const advanced = (floor ?? 0) > (tx.priorFloor ?? 0);
    if (failed.rate && !advanced) throw Error("unknown");
    const kept = advanced ? tx.prior.filter(t => t >= (floor ?? 0)) : tx.prior;
    const expected = advanced && !kept.length ? [0] : kept;
    if (expected.length !== times.length || expected.some((v, i) => v !== times[i])) throw Error("unknown");
  }
  return plan(tx.input, head, { version, times, floor });
}

export async function post(db: DynamoDBClient, tx: Plan) {
  if (await db.config.maxAttempts() !== 1) throw Error("disable SDK retries");
  for (let attempt = 1; attempt <= 3; attempt++) {
    let failure: unknown;
    if (tx.command) {
      try { await db.send(tx.command); return tx.id; }
      catch (error) { failure = error; }
    }
    // A missing record alone never proves rollback after a lost response.
    const row = await strong(db, get(tx.replay));
    if (row) {
      const id = integer(row, "id");
      if (!id || !row.fingerprint?.S) throw Error("unknown");
      if (row.fingerprint.S !== tx.fingerprint) throw Error("conflict");
      return id;
    }
    if (!tx.command) throw Error("rate limit");
    const failed = conditions(failure, tx);
    if (attempt === 3 && !failed.thread) break;
    tx = await refresh(db, tx, failed);
  }
  throw Error("retry exhausted");
}

export async function ack(db: DynamoDBClient, reader: Sender, upTo: number) {
  if (!Number.isSafeInteger(upTo) || upTo < 1) throw Error("invalid ACK");
  let state = await strong(db, get());
  const ceiling = Math.min(upTo, integer(state, "head"));
  for (let attempt = 0; attempt < 3; attempt++) {
    const prev = integer(state, cursor(reader)), generation = integer(state, "cleanupGeneration");
    if (integer(state, "head") < Math.max(prev, ceiling)) throw Error("unknown");
    if (prev >= ceiling) return 0;
    const cutoff = integer(state, "cutoffMs");
    let start: Item | undefined, count = 0;
    do {
      const page = await db.send(countPage(reader, prev, ceiling, cutoff, start));
      if (page.Count === undefined || !Number.isSafeInteger(page.Count) || page.Count < 0) throw Error("unknown");
      count += page.Count;
      const next = page.LastEvaluatedKey;
      if (!next || !Object.keys(next).length) break;
      const sk = next.sk?.S;
      if (next.pk?.S !== "MSG" || !sk || !/^\d{16}$/.test(sk) ||
          +sk <= Number(start?.sk?.S ?? prev) || +sk > ceiling) throw Error("unknown");
      start = next;
    } while (true);
    if (count > ceiling - prev) throw Error("unknown");
    try { await db.send(advance(reader, prev, ceiling, generation)); return count; }
    catch (error) {
      state = await strong(db, get());
      if (!(error instanceof ConditionalCheckFailedException)) throw Error("unknown");
    }
  }
  throw Error("retry exhausted");
}
