-- +goose Up
-- LAP v0.1 Canonical SQLite Schema (WAL + FTS5)
-- Language-agnostic source of truth shared by Go (Bun + Goose + modernc.org/sqlite) and future Rust (rusqlite/sqlx).

CREATE TABLE IF NOT EXISTS sessions (
  session_uri       TEXT PRIMARY KEY,
  driver            TEXT NOT NULL,
  path              TEXT,
  ownership         TEXT NOT NULL,     -- managed | attached | external_mcp | ui_bridged | observed
  cwd               TEXT,
  git_repo          TEXT,
  git_branch        TEXT,
  pid               INTEGER,
  proc_start_ms     INTEGER,
  socket_path       TEXT,
  substrate_ref     TEXT,              -- e.g. rex:$REX_BLOCK or tmux:%3
  status            TEXT NOT NULL,     -- starting|idle|running|blocked|stopped|crashed
  blocked_kind      TEXT,              -- permission|question|auth
  capabilities_json TEXT NOT NULL DEFAULT '{}',
  updated_at        INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sessions_driver_status ON sessions(driver, status);
CREATE INDEX IF NOT EXISTS idx_sessions_cwd ON sessions(cwd);

CREATE TABLE IF NOT EXISTS messages (
  id                TEXT PRIMARY KEY,
  thread_id         TEXT,
  reply_to          TEXT,
  from_uri          TEXT NOT NULL,
  to_uri            TEXT,
  channel           TEXT,
  body              TEXT NOT NULL,
  artifacts_json    TEXT,
  delivered_at      INTEGER,
  acked_at          INTEGER,
  created_at        INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_messages_to_unacked ON messages(to_uri, acked_at, created_at);
CREATE INDEX IF NOT EXISTS idx_messages_channel ON messages(channel, created_at);

CREATE TABLE IF NOT EXISTS tasks (
  id                TEXT PRIMARY KEY,
  team_id           TEXT NOT NULL,
  subject           TEXT NOT NULL,
  description       TEXT NOT NULL,
  status            TEXT NOT NULL,     -- pending|claimed|in_progress|gated|completed|failed|cancelled
  owner_uri         TEXT,
  blocked_by_json   TEXT NOT NULL DEFAULT '[]',
  gate_json         TEXT,
  result_json       TEXT,
  updated_at        INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tasks_team_status ON tasks(team_id, status);

CREATE TABLE IF NOT EXISTS transcript_sources (
  source_id         TEXT PRIMARY KEY,
  driver            TEXT NOT NULL,
  session_uri       TEXT NOT NULL,
  source_kind       TEXT NOT NULL,     -- jsonl | sqlite | api | dom
  locator           TEXT NOT NULL,
  cursor_token      TEXT NOT NULL DEFAULT '0',
  mtime_ms          INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS transcript_events (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  session_uri       TEXT NOT NULL,
  turn_id           TEXT,
  seq               INTEGER NOT NULL,
  role              TEXT NOT NULL,     -- user|assistant|tool|system
  kind              TEXT NOT NULL,     -- message|thinking|tool_call|tool_result|file_edit|error
  tool_name         TEXT,
  files_touched     TEXT,              -- JSON array
  text_snippet      TEXT,              -- truncated <= 4096 bytes for FTS5
  raw_file          TEXT NOT NULL,
  raw_offset        INTEGER NOT NULL,
  raw_len           INTEGER NOT NULL,
  created_at        INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_transcript_events_session ON transcript_events(session_uri, seq);

CREATE VIRTUAL TABLE IF NOT EXISTS transcript_fts USING fts5(
  text_snippet,
  tool_name,
  files_touched,
  content='transcript_events',
  content_rowid='id'
);

-- +goose StatementBegin
CREATE TRIGGER IF NOT EXISTS transcript_events_ai AFTER INSERT ON transcript_events BEGIN
  INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched)
  VALUES (new.id, new.text_snippet, new.tool_name, new.files_touched);
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER IF NOT EXISTS transcript_events_ad AFTER DELETE ON transcript_events BEGIN
  INSERT INTO transcript_fts(transcript_fts, rowid, text_snippet, tool_name, files_touched)
  VALUES ('delete', old.id, old.text_snippet, old.tool_name, old.files_touched);
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER IF NOT EXISTS transcript_events_au AFTER UPDATE ON transcript_events BEGIN
  INSERT INTO transcript_fts(transcript_fts, rowid, text_snippet, tool_name, files_touched)
  VALUES ('delete', old.id, old.text_snippet, old.tool_name, old.files_touched);
  INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched)
  VALUES (new.id, new.text_snippet, new.tool_name, new.files_touched);
END;
-- +goose StatementEnd

-- +goose Down
DROP TRIGGER IF EXISTS transcript_events_au;
DROP TRIGGER IF EXISTS transcript_events_ad;
DROP TRIGGER IF EXISTS transcript_events_ai;
DROP TABLE IF EXISTS transcript_fts;
DROP TABLE IF EXISTS transcript_events;
DROP TABLE IF EXISTS transcript_sources;
DROP TABLE IF EXISTS tasks;
DROP TABLE IF EXISTS messages;
DROP TABLE IF EXISTS sessions;
