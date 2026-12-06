-- +goose Up
-- LAP v0.1 Lifecycle Events & Watch Subscriptions

CREATE TABLE IF NOT EXISTS lifecycle_events (
  seq            INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id       TEXT NOT NULL UNIQUE,
  session_uri    TEXT NOT NULL,
  turn_id        TEXT,
  turn_seq       INTEGER NOT NULL DEFAULT 0,
  method         TEXT NOT NULL,
  kind           TEXT NOT NULL,
  status         TEXT NOT NULL,
  end_reason     TEXT,
  work_pending   INTEGER NOT NULL DEFAULT 0,
  output_snippet TEXT,
  evidence_json  TEXT NOT NULL DEFAULT '{}',
  created_at     INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_lifecycle_events_session_seq ON lifecycle_events(session_uri, seq);
CREATE INDEX IF NOT EXISTS idx_lifecycle_events_turn ON lifecycle_events(session_uri, turn_id);

CREATE TABLE IF NOT EXISTS watch_subscriptions (
  id                  TEXT PRIMARY KEY,
  dedup_key           TEXT,
  target_uri          TEXT NOT NULL,
  subscriber_uri      TEXT,
  turn_scope          TEXT NOT NULL,
  wait_until          TEXT NOT NULL DEFAULT 'quiescent',
  target_turn_id      TEXT,
  baseline_turn_seq   INTEGER NOT NULL DEFAULT 0,
  baseline_event_seq  INTEGER NOT NULL DEFAULT 0,
  once                INTEGER NOT NULL DEFAULT 0,
  status              TEXT NOT NULL,
  watcher_pid         INTEGER NOT NULL DEFAULT 0,
  lease_until_ms      INTEGER NOT NULL DEFAULT 0,
  expires_at_ms       INTEGER NOT NULL DEFAULT 0,
  last_event_seq      INTEGER NOT NULL DEFAULT 0,
  acked_event_seq     INTEGER NOT NULL DEFAULT 0,
  result_turn_id      TEXT,
  result_status       TEXT,
  result_end_reason   TEXT,
  delivery_channel    TEXT,
  delivery_state      TEXT,
  wakeup_triggered    INTEGER NOT NULL DEFAULT 0,
  notification_msg_id TEXT,
  last_error          TEXT,
  created_at          INTEGER NOT NULL,
  updated_at          INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_watch_subs_status_lease ON watch_subscriptions(status, lease_until_ms, expires_at_ms);
CREATE INDEX IF NOT EXISTS idx_watch_subs_target ON watch_subscriptions(target_uri, status);
CREATE INDEX IF NOT EXISTS idx_watch_subs_dedup ON watch_subscriptions(dedup_key, status);

-- +goose Down
DROP TABLE IF EXISTS watch_subscriptions;
DROP TABLE IF EXISTS lifecycle_events;
