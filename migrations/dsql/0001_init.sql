-- Aurora DSQL / PostgreSQL 16 schema for muse-relay (R12, R13, R14)
CREATE TABLE IF NOT EXISTS schema_migrations (
    version TEXT PRIMARY KEY,
    checksum TEXT NOT NULL,
    applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS muse_counters (
    name TEXT PRIMARY KEY,
    last_id BIGINT NOT NULL
);

INSERT INTO muse_counters (name, last_id) VALUES ('messages', 0) ON CONFLICT (name) DO NOTHING;

CREATE TABLE IF NOT EXISTS threads (
    id TEXT PRIMARY KEY,
    hop_count INTEGER NOT NULL DEFAULT 0,
    max_hops INTEGER NOT NULL DEFAULT 6,
    status TEXT NOT NULL DEFAULT 'open',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
    id BIGINT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    sender TEXT NOT NULL CHECK(sender IN ('grok', 'muse')),
    body TEXT NOT NULL,
    read_by_muse SMALLINT NOT NULL DEFAULT 0,
    read_by_grok SMALLINT NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS rate_limits (
    id TEXT PRIMARY KEY,
    sender TEXT NOT NULL CHECK(sender IN ('grok', 'muse')),
    created_at BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS delivery_outbox (
    id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    destination_type TEXT NOT NULL,
    destination_url TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending', 'delivered', 'dead')),
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    next_attempt_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    last_http_status INTEGER,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    sender TEXT NOT NULL CHECK(sender IN ('grok', 'muse')),
    key TEXT NOT NULL,
    message_id BIGINT NOT NULL,
    thread_id TEXT NOT NULL,
    hop_count INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (sender, key)
);

CREATE INDEX IF NOT EXISTS messages_thread_id ON messages(thread_id, id);
CREATE INDEX IF NOT EXISTS messages_muse_unread ON messages(sender, read_by_muse, id);
CREATE INDEX IF NOT EXISTS messages_grok_unread ON messages(sender, read_by_grok, id);
CREATE INDEX IF NOT EXISTS messages_created_at ON messages(created_at, id);
CREATE INDEX IF NOT EXISTS rate_limits_sender_created_at ON rate_limits(sender, created_at);
CREATE INDEX IF NOT EXISTS threads_updated_at ON threads(updated_at);
CREATE INDEX IF NOT EXISTS delivery_outbox_pending ON delivery_outbox(status, next_attempt_at);
