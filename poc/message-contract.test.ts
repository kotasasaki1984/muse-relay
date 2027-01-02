import { expect, it } from "vitest";
import { createSqliteD1 } from "../test/helpers/sqlite-d1";
import { ackMessages } from "../src/relay";
import { GlobalModel, day, type Sender } from "./global-message-model";
import { firstReply, page, signal, sortKey } from "./message-query-plan";
import { ack, receive } from "./ack-client";

const msg = (n: number, sender: Sender = "grok", at = 0, thread = String(n)) =>
  ({ key: String(n), sender, text: "synthetic", at, thread });

it("replans a stale HEAD and resolves a concurrent same-key winner", () => {
  const db = new GlobalModel();
  expect(db.post(msg(2), i => { if (!i) db.post(msg(1, "muse")); })).toBe(2);
  expect(db.strongReads).toBe(1);
  expect(db.post(msg(3), () => db.post(msg(3)))).toBe(3);
  expect(db.read().rows.map(r => r.id)).toEqual([1, 2, 3]);
  expect(db.post(msg(3, "muse"))).toBe(4);
});
it("bounds retries and rechecks quota when a competing post wins the final slot", () => {
  const db = new GlobalModel();
  expect(() => db.post(msg(9), i => db.post(msg(i)))).toThrow("retry_exhausted");
  expect(db.strongReads).toBe(3);
  db.post(msg(3));
  const race = (i: number) => { if (!i) db.post(msg(4)); };
  expect(() => db.post(msg(9), race)).toThrow("rate_limit");
  expect(db.read().head).toBe(5);
  expect(db.read().keys.size).toBe(5);
});
it("rolls back the whole post and resolves lost responses by strong read", () => {
  const db = new GlobalModel(), p = msg(1, "muse"), before = db.read();
  expect(() => db.post(p, "abort")).toThrow("aborted");
  expect(db.strongReads).toBe(2);
  expect(db.read()).toEqual(before);
  expect(db.post(p, "lost")).toBe(1);
  expect(db.strongReads).toBe(4);
  const committed = db.read();
  expect(db.post(p)).toBe(1);
  expect(() => db.post({ ...p, text: "changed" })).toThrow("conflict");
  expect(db.read()).toEqual(committed);
});
it("matches D1 global ACK counts across threads, senders and future IDs", async () => {
  const model = new GlobalModel(), { db, sqlite } = createSqliteD1();
  const add = sqlite.prepare("INSERT INTO messages(thread_id,sender,body,created_at) VALUES(?,?,?,?)");
  try {
    for (const p of [msg(1), msg(2, "muse"), msg(3)]) {
      model.post(p);
      add.run(p.thread, p.sender, p.text, new Date(p.at).toISOString());
    }
    for (const [who, id] of [["muse", 999], ["grok", 2], ["muse", 999], ["muse", 1]] as const)
      expect(ack(model, who, id)).toEqual(await ackMessages(db, who, { up_to_id: id }));
    model.post(msg(4));
    expect(signal(model.read())).toMatchObject({ unread: 1, latest_id: 4 });
    expect(() => ack(model, "muse", 0)).toThrow("invalid_up_to_id");
  } finally { sqlite.close(); }
});
it("recounts on ACK contention without advancing beyond the initial HEAD", () => {
  const db = new GlobalModel();
  db.post(msg(1));
  db.post(msg(2));
  const result = ack(db, "muse", 999, () => {
    expect(ack(db, "muse", 1).updated).toBe(1);
    db.post(msg(3));
  });
  expect(result.updated).toBe(1);
  expect(db.read().ack.muse).toBe(2);
});
it("pages the ordered snapshot and does not ACK partial consumption", async () => {
  const db = new GlobalModel();
  for (let i = 0; i < 21; i++) db.post(msg(i, "grok", Math.floor(i / 5) * 60_000));
  const s = db.read(), first = page(s, "muse", { limit: 500 });
  expect(first).toMatchObject({ cursor: 20, more: true });
  expect(page(s, "muse", { since: first.cursor }).rows.map(r => r.id)).toEqual([21]);
  expect(firstReply(s, "11", 1)?.id).toBe(12);
  expect(firstReply(s, "11", 12)).toBeNull();
  expect(sortKey(9) < sortKey(10)).toBe(true);
  await expect(receive(db, "muse", async r => { if (r.id === 21) throw Error("stop"); })).rejects.toThrow("stop");
  expect(signal(db.read()).unread).toBe(21);
  expect(await receive(db, "muse", async r => { if (r.id === 1) db.post(msg(22, "grok", 300_000)); })).toBe(21);
  expect(signal(db.read())).toMatchObject({ latest_id: 22, unread: 1 });
});
it("uses strict rolling windows per sender and leaves rejected writes empty", () => {
  const db = new GlobalModel();
  for (let i = 0; i < 5; i++) db.post(msg(i));
  const before = db.read();
  expect(() => db.post(msg(5, "grok", 59_999))).toThrow("rate_limit");
  expect(db.read()).toEqual(before);
  expect(db.post(msg(5, "muse"))).toBe(6);
  for (let i = 5; i < 30; i++) db.post(msg(i, "grok", Math.floor(i / 5) * 60_000));
  expect(() => db.post(msg(30, "grok", 3_599_999))).toThrow("rate_limit");
  expect(db.post(msg(30, "grok", 3_600_000))).toBe(32);
});
it("limits a shared thread to six hops", () => {
  const db = new GlobalModel();
  for (let i = 0; i < 6; i++) db.post(msg(i, i % 2 ? "muse" : "grok", 0, "one"));
  expect(() => db.post(msg(7, "muse", 0, "one"))).toThrow("max_hops");
  expect(db.read().rates).toHaveLength(6);
});
it("keeps exact 30d and 2h boundaries, pending events and monotonic HEAD", () => {
  const db = new GlobalModel(), now = 31 * day;
  for (const d of [-1, 0, 1]) db.post(msg(d, "muse", now - 30 * day + d));
  for (const d of [-1, 0, 1]) db.post(msg(d, "grok", now - 7_200_000 + d));
  expect(page(db.read(), "grok").rows).toHaveLength(3);
  db.cleanup(now);
  expect(page(db.read(), "grok").rows.map(r => r.id)).toEqual([2, 3]);
  expect(db.read().rates.map(r => r.at)).toEqual([now - 7_200_000, now - 7_199_999]);
  expect(db.purgeTTL()).toBe(5);
  db.cleanup(now + 31 * day);
  expect(db.read().threads.size).toBe(0);
  expect(db.read().keys.size).toBe(0);
  expect(db.read().pending.size).toBe(3);
  expect(db.delivered(1)).toBe(true);
  expect(db.delivered(1)).toBe(false);
  expect(db.post(msg(10, "muse", now + 32 * day))).toBe(7);
});
