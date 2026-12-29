export type Sender = "muse" | "grok";
export type WriteMode = "writable" | "readonly";
export type SignalAuthMode = "token" | "open";
export type OutboxStatus = "pending" | "in_flight" | "delivered" | "dead";

export interface ThreadRecord {
  id: string;
  created_at: string;
  updated_at: string;
}

export interface MessageRecord {
  id: number;
  thread_id: string;
  sender: Sender;
  body: string;
  created_at: string;
  acked_at: string | null;
}

export interface OutboxRecord {
  id: string;
  event_id: string;
  destination_url: string;
  payload_json: string;
  status: OutboxStatus;
  attempts: number;
  next_attempt_at: string;
  lease_owner: string | null;
  lease_until: string | null;
  last_error: string | null;
  created_at: string;
  updated_at: string;
  expires_at: string;
}

export interface PostMessageInput {
  threadId: string;
  sender: Sender;
  body: string;
  nowIso: string;
  rateLimitWindowStartIso: string;
  rateLimitMax: number;
  idempotencyKey?: string | null;
  idempotencyExpiresAtIso?: string;
  outbox?: {
    id: string;
    eventId: string;
    destinationUrl: string;
    payloadBuilder: (messageId: number) => string;
    expiresAtIso: string;
  } | null;
}

export type PostMessageResult =
  | { ok: true; message: MessageRecord; replayed: boolean; outboxId: string | null }
  | { ok: false; reason: "rate_limited" }
  | { ok: false; reason: "idempotency_conflict" };

export interface ListMessagesInput {
  threadId: string;
  sinceId: number;
  limit: number;
  unackedOnly: boolean;
}

export interface ListMessagesResult {
  thread: ThreadRecord | null;
  messages: MessageRecord[];
  /** Last returned message ID (cursor for next page), or sinceId if empty. Never skips unread rows. */
  nextCursorId: number;
  /** Consistent max message ID observed in this thread at query time. */
  snapshotMaxId: number;
}

export interface AckResult {
  acked: number;
  effectiveUpToId: number;
  truncated: boolean;
}

export interface CleanupResult {
  deletedMessages: number;
  deletedRateLimits: number;
  deletedOutbox: number;
  deletedIdempotencyKeys: number;
  totalDeleted: number;
  truncated: boolean;
}

export interface MuseRepository {
  postMessage(input: PostMessageInput): Promise<PostMessageResult>;
  listMessages(input: ListMessagesInput): Promise<ListMessagesResult>;
  ackMessages(threadId: string, upToId: number, nowIso: string, maxRows?: number): Promise<AckResult>;
  getLatestMessage(threadId: string): Promise<MessageRecord | null>;
  listThreads(limit: number): Promise<ThreadRecord[]>;
  claimDueOutbox(limit: number, nowIso: string, leaseOwner: string, leaseSeconds: number): Promise<OutboxRecord[]>;
  claimOutboxById(id: string, nowIso: string, leaseOwner: string, leaseSeconds: number): Promise<OutboxRecord | null>;
  markOutboxDelivered(id: string, leaseOwner: string, nowIso: string): Promise<boolean>;
  markOutboxRetry(
    id: string,
    leaseOwner: string,
    attempts: number,
    nextAttemptAtIso: string,
    lastError: string,
    nowIso: string,
  ): Promise<boolean>;
  markOutboxDead(id: string, leaseOwner: string, attempts: number, lastError: string, nowIso: string): Promise<boolean>;
  cleanupBounded(
    cutoffs: {
      messageCutoffIso: string;
      rateLimitCutoffIso: string;
      outboxCutoffIso: string;
      nowIso: string;
    },
    maxTotalRows?: number,
  ): Promise<CleanupResult>;
  countPendingOutbox(): Promise<number>;
}

export interface MuseAwsConfig {
  MUSE_API_TOKEN?: string;
  MUSE_API_TOKEN_NEXT?: string;
  GROK_API_TOKEN?: string;
  GROK_API_TOKEN_NEXT?: string;
  MUSE_SIGNAL_TOKEN?: string;
  MUSE_SIGNAL_TOKEN_NEXT?: string;
  MUSE_SIGNAL_AUTH_MODE?: SignalAuthMode;
  GROK_WEBHOOK_URL?: string;
  WEBHOOK_SIGNING_SECRET?: string;
  WEBHOOK_SIGNING_SECRET_NEXT?: string;
  WEBHOOK_ALLOWED_HOSTS?: string;
  PUBLIC_ORIGIN: string;
  SIGNAL_MINIMAL?: string;
  WRITE_MODE?: WriteMode;
}

export interface OutboxNotifier {
  enqueue(outboxId: string): Promise<void>;
}

export interface DeadLetterNotifier {
  sendDead(record: OutboxRecord, reason: string): Promise<void>;
}

export interface SecretProvider {
  getSecrets(nowMs?: number): Promise<Record<string, string>>;
}
