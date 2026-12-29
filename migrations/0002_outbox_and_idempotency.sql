-- Transactional outbox for durable webhook delivery (R6) and idempotency keys (R4)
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

CREATE INDEX IF NOT EXISTS delivery_outbox_pending ON delivery_outbox(status, next_attempt_at);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    sender TEXT NOT NULL CHECK(sender IN ('grok', 'muse')),
    key TEXT NOT NULL,
    message_id INTEGER NOT NULL,
    thread_id TEXT NOT NULL,
    hop_count INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (sender, key)
);
