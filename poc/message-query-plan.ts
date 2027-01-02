import type { GlobalModel, Message, Sender } from "./global-message-model";

type Snapshot = ReturnType<GlobalModel["read"]>;
type Options = { since?: number; limit?: number; thread?: string; unread?: boolean };
export const sortKey = (id: number) => String(id).padStart(16, "0");

// One strongly consistent ordered stream. Bound every continuation by the original HEAD.
export function page(s: Snapshot, reader: Sender, options: Options = {}) {
  const { since = 0, limit = 20, thread, unread = false } = options;
  if (!Number.isSafeInteger(since) || since < 0 || !Number.isSafeInteger(limit))
    throw Error("invalid_cursor");
  const size = Math.min(20, Math.max(1, limit));
  const start = unread ? Math.max(since, s.ack[reader]) : since;
  const rows: Message[] = [];
  for (const r of s.rows) {
    if (sortKey(r.id) <= sortKey(start) || r.sender === reader || sortKey(r.id) > sortKey(s.head)) continue;
    if (thread !== undefined && thread !== r.thread) continue;
    if (rows.length === size) return { rows, cursor: rows.at(-1)!.id, more: true };
    rows.push(r);
  }
  return { rows, cursor: rows.at(-1)?.id ?? since, more: false };
}

export function signal(s: Snapshot) {
  const unread = s.rows.filter(r => r.sender === "grok" && r.id > s.ack.muse);
  const last = unread.at(-1);
  return { has_unread: !!last, unread: unread.length, latest_id: last?.id ?? 0,
    latest_at: last ? new Date(last.at).toISOString() : null };
}

export function firstReply(s: Snapshot, thread: string, since: number) {
  return page(s, "muse", { since, thread, limit: 1 }).rows[0] ?? null;
}
