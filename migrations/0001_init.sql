CREATE TABLE threads (
    id TEXT PRIMARY KEY,
    hop_count INTEGER NOT NULL DEFAULT 0,
    max_hops INTEGER NOT NULL DEFAULT 6,
    status TEXT NOT NULL DEFAULT 'open',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id TEXT NOT NULL,
    sender TEXT NOT NULL CHECK(sender IN ('grok', 'muse')),
    body TEXT NOT NULL,
    read_by_muse INTEGER NOT NULL DEFAULT 0,
    read_by_grok INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE TABLE rate_limits (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sender TEXT NOT NULL CHECK(sender IN ('grok', 'muse')),
    created_at INTEGER NOT NULL
);

CREATE INDEX messages_thread_id ON messages(thread_id, id);
CREATE INDEX messages_muse_unread ON messages(sender, read_by_muse, id);
CREATE INDEX messages_grok_unread ON messages(sender, read_by_grok, id);
CREATE INDEX messages_created_at ON messages(created_at);
CREATE INDEX rate_limits_sender_created_at ON rate_limits(sender, created_at);
CREATE INDEX threads_updated_at ON threads(updated_at);
