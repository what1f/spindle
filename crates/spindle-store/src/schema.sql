PRAGMA busy_timeout = 5000;
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

BEGIN;
CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY NOT NULL,
    title TEXT NOT NULL,
    node_id TEXT NOT NULL DEFAULT 'local',
    runtime_kind TEXT NOT NULL,
    agent_command TEXT NOT NULL,
    cwd TEXT NOT NULL,
    state TEXT NOT NULL,
    platform TEXT NOT NULL,
    chat_id TEXT NOT NULL,
    root_message_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    thread_url TEXT,
    p2p_entry_message_id TEXT,
    worker_bot_id TEXT NOT NULL,
    worker_bot_name TEXT NOT NULL,
    runtime_ref TEXT,
    owned_runtime INTEGER NOT NULL DEFAULT 1,
    last_seen_entry_id INTEGER NOT NULL DEFAULT 0,
    watch_events_json TEXT NOT NULL,
    notify_mentions_json TEXT NOT NULL,
    metadata_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS sessions_root ON sessions(platform, chat_id, root_message_id);
CREATE INDEX IF NOT EXISTS sessions_thread ON sessions(platform, chat_id, thread_id);

CREATE TABLE IF NOT EXISTS context_entries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    kind TEXT NOT NULL,
    actor_json TEXT NOT NULL,
    text TEXT NOT NULL,
    mentions_json TEXT NOT NULL,
    im_message_id TEXT,
    metadata_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS context_session ON context_entries(session_id, id);

CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    kind TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_session ON events(session_id, seq);
CREATE INDEX IF NOT EXISTS events_kind ON events(kind, seq);

CREATE TABLE IF NOT EXISTS approvals (
    id TEXT PRIMARY KEY NOT NULL,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    options_json TEXT NOT NULL,
    status TEXT NOT NULL,
    selected_option_id TEXT,
    resolved_by_json TEXT,
    im_message_id TEXT,
    created_at TEXT NOT NULL,
    resolved_at TEXT
);

CREATE TABLE IF NOT EXISTS outbound_messages (
    platform TEXT NOT NULL,
    im_message_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (platform, im_message_id)
);
CREATE TABLE IF NOT EXISTS dedicated_groups (
    platform TEXT NOT NULL,
    owner_key TEXT NOT NULL,
    chat_id TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (platform, owner_key)
);
COMMIT;
