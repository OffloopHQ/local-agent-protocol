-- +goose Up
CREATE TABLE IF NOT EXISTS mcp_event_subscriptions (
    id                TEXT PRIMARY KEY,
    event_name        TEXT NOT NULL,
    arguments_json    TEXT NOT NULL DEFAULT '{}',
    delivery_mode     TEXT NOT NULL DEFAULT 'webhook',
    callback_url      TEXT NOT NULL,
    signing_secret    TEXT NOT NULL,
    status            TEXT NOT NULL DEFAULT 'active',
    cursor            TEXT NOT NULL DEFAULT '',
    expires_at_ms     INTEGER NOT NULL DEFAULT 0,
    last_delivered_at INTEGER NOT NULL DEFAULT 0,
    last_event_id     TEXT NOT NULL DEFAULT '',
    last_error        TEXT NOT NULL DEFAULT '',
    created_at        INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_mcp_event_subs_active
    ON mcp_event_subscriptions(status, event_name, expires_at_ms);

-- +goose Down
DROP TABLE IF EXISTS mcp_event_subscriptions;
