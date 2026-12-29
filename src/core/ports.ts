import type { Message, PostedMessage, Sender } from "../types";

export type WriteMode = "writable" | "readonly";

export interface OutboxRecord {
  id: string;
  event_id: string;
  destination_type: "grok_webhook";
  destination_url: string;
  payload_json: string;
  idempotency_key: string;
  status: "pending" | "delivered" | "dead";
  attempts: number;
  max_attempts: number;
  next_attempt_at: string;
  expires_at: string;
  last_http_status: number | null;
  last_error: string | null;
  created_at: string;
  updated_at: string;
}

export interface PostMessageInput {
  sender: Sender;
  threadId: string;
  text: string;
  createdAt: string;
  timestampMs: number;
  minuteAgoMs: number;
  hourAgoMs: number;
  idempotencyKey?: string;
  outbox?: {
    id: string;
    eventId: string;
    destinationUrl: string;
    expiresAt: string;
  };
}

export interface PostMessageResult {
  posted: PostedMessage;
  replayed: boolean;
  outboxId?: string;
}

export interface ListMessagesInput {
  sender: Sender;
  thread_id?: string;
  since: number;
  unread_only: boolean;
  limit: number;
}

export interface ListMessagesResult {
  messages: Message[];
  snapshot_max_id: number;
}

export interface SignalSummary {
  has_unread: boolean;
  unread: number;
  latest_id: number;
  latest_at: string | null;
}

export interface CleanupResult {
  messagesDeleted: number;
  rateLimitsDeleted: number;
  threadsDeleted: number;
  outboxDeleted: number;
}

export interface MuseRepository {
  postMessageAtomic(input: PostMessageInput): Promise<PostMessageResult>;
  listMessages(input: ListMessagesInput): Promise<ListMessagesResult>;
  ackMessages(sender: Sender, upToId: number): Promise<number>;
  getSignal(): Promise<SignalSummary>;
  findReplyAfter(threadId: string, afterId: number): Promise<Message | null>;
  claimPendingOutbox(limit: number, nowIso: string, onlyId?: string): Promise<OutboxRecord[]>;
  getOutboxById(id: string): Promise<OutboxRecord | null>;
  markOutboxDelivered(id: string, httpStatus: number, nowIso: string): Promise<void>;
  markOutboxRetry(id: string, attempts: number, nextAttemptAt: string, httpStatus: number | null, errorCode: string, nowIso: string): Promise<void>;
  markOutboxDead(id: string, attempts: number, httpStatus: number | null, errorCode: string, nowIso: string): Promise<void>;
  countPendingOutbox(): Promise<number>;
  cleanupBatch(cutoffIso: string, rateLimitCutoffMs: number, batchSize?: number): Promise<CleanupResult>;
}

export interface SecretProvider {
  load(): Promise<Record<string, string | undefined>>;
}

export interface OutboxNotifier {
  enqueue(outboxId: string): Promise<void>;
}

export interface MuseConfig {
  GROK_RELAY_KEY: string;
  GROK_RELAY_KEY_NEXT?: string;
  MUSE_CONNECTOR_KEY: string;
  MUSE_CONNECTOR_KEY_NEXT?: string;
  MUSE_SIGNAL_TOKEN?: string;
  MUSE_SIGNAL_TOKEN_NEXT?: string;
  SIGNAL_MINIMAL?: string;
  GROK_WEBHOOK_URL?: string;
  GROK_WEBHOOK_SECRET?: string;
  GROK_WEBHOOK_AUTH_HEADER?: string;
  ALLOWED_WEBHOOK_HOSTS?: string;
  BLOCKED_KEYWORDS?: string;
  OPENAPI_REQUIRE_AUTH?: string;
  PUBLIC_ORIGIN?: string;
  WRITE_MODE?: WriteMode;
}
