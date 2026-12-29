import type { WriteMode } from "./core/ports";

export type Sender = "grok" | "muse";

export interface Env {
  DB: D1Database;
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

export interface AppOptions {
  now?: () => Date;
  fetchImpl?: typeof fetch;
  askTimeoutMs?: number;
  askPollIntervalMs?: number;
}

export interface Message {
  id: number;
  thread_id: string;
  sender: Sender;
  text: string;
  created_at: string;
}

export interface PostedMessage {
  id: number;
  thread_id: string;
  hop_count: number;
}
