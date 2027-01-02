import type { GlobalModel, Message, Sender } from "./global-message-model";
import { page } from "./message-query-plan";

// The public ACK is global across threads. Freeze the ceiling before any retry.
export function ack(db: GlobalModel, reader: Sender, upTo: number, race?: () => void) {
  if (!Number.isSafeInteger(upTo) || upTo < 1) throw Error("invalid_up_to_id");
  let s = db.read();
  const ceiling = Math.min(upTo, s.head);
  const result = (updated: number) => ({ ok: true, up_to_id: upTo, updated });
  for (let attempt = 0; attempt < 3; attempt++) {
    const prev = s.ack[reader];
    if (ceiling <= prev) return result(0);
    const count = s.rows.filter(r => r.sender !== reader && r.id > prev && r.id <= ceiling).length;
    if (!attempt) race?.();
    // Either another ACK or a sweep can invalidate this count. Keep the original ceiling.
    if (db.advance(reader, prev, ceiling, s.cleanupGeneration)) return result(count);
    s = db.read();
  }
  throw Error("retry_exhausted");
}

// A filtered page cannot justify a global ACK. Consume the whole unread snapshot first.
export async function receive(db: GlobalModel, reader: Sender, consume: (r: Message) => Promise<void>) {
  const snapshot = db.read();
  let since = 0;
  for (;;) {
    const batch = page(snapshot, reader, { since, unread: true });
    for (const row of batch.rows) await consume(row);
    since = batch.cursor;
    if (!batch.more) break;
  }
  return since ? ack(db, reader, since).updated : 0;
}
