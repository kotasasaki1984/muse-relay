import { createHash } from "node:crypto";

export type Sender = "muse" | "grok";
export type Post = { sender: Sender; thread: string; text: string; key: string; at: number };
export type Message = Post & { id: number };
type Event = Pick<Message, "id" | "thread" | "at">;
type Replay = { id: number; fingerprint: string };
const digest = (...fields: string[]) => createHash("sha256").update(JSON.stringify(fields)).digest("hex");
export const day = 86_400_000;

export class GlobalModel {
  private state = {
    cleanupGeneration: 0,
    head: 0, rows: [] as Message[], rates: [] as Pick<Post, "sender" | "at">[],
    threads: new Map<string, { hops: number; at: number }>(),
    keys: new Map<string, Replay & { at: number }>(),
    pendingReplays: new Map<string, Replay>(),
    pending: new Map<number, Event>(), ack: { muse: 0, grok: 0 },
  };
  // Only model the TTL backlog size. Never queue expired bodies for later disposal.
  private expiredCount = 0;
  purgeTTL() {
    const count = this.expiredCount;
    this.expiredCount = 0;
    return count;
  }
  strongReads = 0;
  read() {
    this.strongReads++;
    return structuredClone(this.state);
  }

  // Interleave another writer after planning, or lose the response after commit.
  post(p: Post, fault?: "abort" | "lost" | ((attempt: number) => void)): number {
    if (!Number.isSafeInteger(p.at) || !p.key || !p.text.trim() || !p.thread.trim()) throw Error("invalid");
    const key = digest(p.sender, p.key);
    const fingerprint = digest(p.thread, p.text);
    const lookup = (s: typeof this.state) => s.keys.get(key) ?? s.pendingReplays.get(key);
    const resolve = () => {
      const saved = lookup(this.read());
      if (saved && saved.fingerprint !== fingerprint) throw Error("conflict");
      return saved?.id;
    };
    for (let attempt = 0; attempt < 3; attempt++) {
      const id = this.state.head + 1;
      if (!Number.isSafeInteger(id)) throw Error("overflow");
      if (typeof fault === "function") fault(attempt);
      // HEAD CAS and conditional key creation gate the entire simulated transaction.
      if (this.state.head !== id - 1 || lookup(this.state)) {
        const savedId = resolve();
        if (savedId !== undefined) return savedId;
        continue;
      }
      const s = structuredClone(this.state);
      const hits = s.rates.filter(r => r.sender === p.sender && r.at > p.at - 3_600_000);
      if (hits.length >= 30 || hits.filter(r => r.at > p.at - 60_000).length >= 5)
        throw Error("rate_limit_exceeded");
      const hops = (s.threads.get(p.thread)?.hops ?? 0) + 1;
      if (hops > 6) throw Error("max_hops_exceeded");
      s.head = id;
      const row = { ...p, id };
      s.rows.push(row);
      s.keys.set(key, { id, at: p.at, fingerprint });
      s.threads.set(p.thread, { hops, at: p.at });
      s.rates.push({ sender: p.sender, at: p.at });
      if (p.sender === "muse") s.pending.set(id, { id, at: p.at, thread: p.thread });
      if (fault === "abort" || fault === "lost") {
        if (fault === "lost") this.state = s;
        const savedId = resolve();
        if (savedId === undefined) throw Error("aborted");
        return savedId;
      }
      this.state = s;
      return id;
    }
    throw Error("retry_exhausted");
  }

  advance(reader: Sender, prev: number, next: number, generation: number) {
    if (this.state.cleanupGeneration !== generation) return false;
    if (!Number.isSafeInteger(next) || this.state.ack[reader] !== prev || next <= prev || next > this.state.head) return false;
    this.state.ack[reader] = next;
    return true;
  }

  delivered(id: number) {
    if (this.state.pending.delete(id)) return true;
    if (this.read().pending.has(id)) throw Error("retry_delivery");
    return false;
  }

  cleanup(now: number) {
    // Publish removals, replay protection and ACK invalidation in the same model step.
    const s = structuredClone(this.state), cutoff = now - 30 * day;
    s.rows = s.rows.filter(r => r.at >= cutoff);
    const removed = this.state.rows.length - s.rows.length;
    if (removed) s.cleanupGeneration++;
    for (const [key, r] of s.keys) {
      if (r.at >= cutoff) continue;
      if (s.pending.has(r.id)) s.pendingReplays.set(key, { id: r.id, fingerprint: r.fingerprint });
      s.keys.delete(key);
    }
    for (const [key, r] of s.pendingReplays)
      if (!s.pending.has(r.id)) s.pendingReplays.delete(key);
    s.rates = s.rates.filter(r => r.at >= now - 7_200_000);
    for (const [thread, t] of s.threads)
      if (t.at < cutoff && !s.rows.some(r => r.thread === thread)) s.threads.delete(thread);
    this.expiredCount += removed + (this.state.rates.length - s.rates.length);
    this.state = s;
  }
}
