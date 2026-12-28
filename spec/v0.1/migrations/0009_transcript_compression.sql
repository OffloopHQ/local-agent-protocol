-- +goose Up
-- LAP v0.1 Schema v9: Normalized session/path refs, optional Zstd cold snippet
-- compression, and Go-maintained contentless_delete FTS5.

CREATE TABLE IF NOT EXISTS transcript_session_refs (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  session_uri       TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS transcript_path_refs (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  raw_file          TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS transcript_storage_meta (
  key               TEXT PRIMARY KEY,
  value             TEXT NOT NULL
);

INSERT OR IGNORE INTO transcript_session_refs (session_uri)
SELECT DISTINCT session_uri FROM transcript_events ORDER BY session_uri;

INSERT OR IGNORE INTO transcript_path_refs (raw_file)
SELECT DISTINCT raw_file FROM transcript_events ORDER BY raw_file;

CREATE TABLE transcript_events_v9 (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  session_ref_id    INTEGER NOT NULL REFERENCES transcript_session_refs(id),
  turn_id           TEXT,
  seq               INTEGER NOT NULL,
  role              TEXT NOT NULL,     -- user|assistant|tool|system
  kind              TEXT NOT NULL,     -- message|thinking|tool_call|tool_result|file_edit|error
  tool_name         TEXT,
  files_touched     TEXT,              -- JSON array
  snippet_codec     INTEGER NOT NULL DEFAULT 0, -- 0=plain, 1=zstd
  text_snippet      TEXT,              -- plaintext when snippet_codec=0
  snippet_blob      BLOB,              -- compressed bytes when snippet_codec!=0
  raw_file_ref_id   INTEGER NOT NULL REFERENCES transcript_path_refs(id),
  raw_offset        INTEGER NOT NULL,
  raw_len           INTEGER NOT NULL,
  created_at        INTEGER NOT NULL
);

INSERT INTO transcript_events_v9 (
  id, session_ref_id, turn_id, seq, role, kind, tool_name, files_touched,
  snippet_codec, text_snippet, snippet_blob,
  raw_file_ref_id, raw_offset, raw_len, created_at
)
SELECT
  te.id,
  sr.id,
  te.turn_id,
  te.seq,
  te.role,
  te.kind,
  te.tool_name,
  te.files_touched,
  0,
  te.text_snippet,
  NULL,
  pr.id,
  te.raw_offset,
  te.raw_len,
  te.created_at
FROM transcript_events te
JOIN transcript_session_refs sr ON sr.session_uri = te.session_uri
JOIN transcript_path_refs pr ON pr.raw_file = te.raw_file
ORDER BY te.id ASC;

DROP TRIGGER IF EXISTS transcript_events_au;
DROP TRIGGER IF EXISTS transcript_events_ad;
DROP TRIGGER IF EXISTS transcript_events_ai;
DROP TABLE IF EXISTS transcript_fts;
DROP TABLE IF EXISTS transcript_events;

ALTER TABLE transcript_events_v9 RENAME TO transcript_events;

CREATE INDEX IF NOT EXISTS idx_transcript_events_session
  ON transcript_events(session_ref_id, seq);

CREATE VIRTUAL TABLE IF NOT EXISTS transcript_fts USING fts5(
  text_snippet,
  tool_name,
  files_touched,
  content='',
  contentless_delete=1
);

INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched)
SELECT id, COALESCE(text_snippet, ''), COALESCE(tool_name, ''), COALESCE(files_touched, '')
FROM transcript_events;

-- +goose Down
-- Refuse downgrade if any row is still stored in a compressed codec; callers
-- must run DecompressAllTranscriptSnippets first so rollback never drops text.
CREATE TEMP TABLE _v9_down_guard (
  ok INTEGER NOT NULL CHECK (ok = 1)
);
INSERT INTO _v9_down_guard (ok)
SELECT CASE
  WHEN EXISTS(SELECT 1 FROM transcript_events WHERE snippet_codec != 0) THEN 0
  ELSE 1
END;
DROP TABLE _v9_down_guard;

CREATE TABLE transcript_events_v8 (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  session_uri       TEXT NOT NULL,
  turn_id           TEXT,
  seq               INTEGER NOT NULL,
  role              TEXT NOT NULL,
  kind              TEXT NOT NULL,
  tool_name         TEXT,
  files_touched     TEXT,
  text_snippet      TEXT,
  raw_file          TEXT NOT NULL,
  raw_offset        INTEGER NOT NULL,
  raw_len           INTEGER NOT NULL,
  created_at        INTEGER NOT NULL
);

INSERT INTO transcript_events_v8 (
  id, session_uri, turn_id, seq, role, kind, tool_name, files_touched,
  text_snippet, raw_file, raw_offset, raw_len, created_at
)
SELECT
  te.id,
  sr.session_uri,
  te.turn_id,
  te.seq,
  te.role,
  te.kind,
  te.tool_name,
  te.files_touched,
  te.text_snippet,
  pr.raw_file,
  te.raw_offset,
  te.raw_len,
  te.created_at
FROM transcript_events te
JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
ORDER BY te.id ASC;

DROP TABLE IF EXISTS transcript_fts;
DROP TABLE IF EXISTS transcript_events;
DROP TABLE IF EXISTS transcript_storage_meta;
DROP TABLE IF EXISTS transcript_path_refs;
DROP TABLE IF EXISTS transcript_session_refs;

ALTER TABLE transcript_events_v8 RENAME TO transcript_events;

CREATE INDEX IF NOT EXISTS idx_transcript_events_session
  ON transcript_events(session_uri, seq);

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

INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched)
SELECT id, COALESCE(text_snippet, ''), COALESCE(tool_name, ''), COALESCE(files_touched, '')
FROM transcript_events;
