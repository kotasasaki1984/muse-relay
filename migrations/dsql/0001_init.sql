-- Aurora DSQL compatible schema for muse-relay (one DDL statement per transaction, no FKs, CREATE INDEX ASYNC)

CREATE TABLE IF NOT EXISTS schema_migrations (
  version TEXT PRIMARY KEY,
  checksum TEXT NOT NULL,
  applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS muse_counters (
  name TEXT PRIMARY KEY,
  next_val BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS threads (
  id TEXT PRIMARY KEY,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
  id BIGINT PRIMARY KEY,
  thread_id TEXT NOT NULL,
  sender TEXT NOT NULL,
  body TEXT NOT NULL,
  created_at TEXT NOT NULL,
  acked_at TEXT
);

CREATE INDEX ASYNC IF NOT EXISTS idx_messages_thread_id ON messages (thread_id, id);

CREATE TABLE IF NOT EXISTS rate_limits (
  id TEXT PRIMARY KEY,
  sender TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE INDEX ASYNC IF NOT EXISTS idx_rate_limits_sender_created ON rate_limits (sender, created_at);

CREATE TABLE IF NOT EXISTS delivery_outbox (
  id TEXT PRIMARY KEY,
  event_id TEXT NOT NULL,
  destination_url TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  status TEXT NOT NULL,
  attempts INTEGER NOT NULL,
  next_attempt_at TEXT NOT NULL,
  lease_owner TEXT,
  lease_until TEXT,
  last_error TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  expires_at TEXT NOT NULL
);

CREATE INDEX ASYNC IF NOT EXISTS idx_outbox_status_next ON delivery_outbox (status, next_attempt_at);

CREATE TABLE IF NOT EXISTS idempotency_keys (
  sender TEXT NOT NULL,
  key TEXT NOT NULL,
  payload_hash TEXT NOT NULL,
  message_id BIGINT NOT NULL,
  created_at TEXT NOT NULL,
  expires_at TEXT NOT NULL,
  PRIMARY KEY (sender, key)
);

CREATE INDEX ASYNC IF NOT EXISTS idx_idempotency_expires ON idempotency_keys (expires_at);
