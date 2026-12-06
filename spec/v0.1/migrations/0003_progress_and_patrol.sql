-- +goose Up
-- LAP v0.1 Proactive Progress Milestones, Blocked Detection, Direct Reply Correlation & Stall Patrol

ALTER TABLE watch_subscriptions ADD COLUMN include_progress INTEGER NOT NULL DEFAULT 1;
ALTER TABLE watch_subscriptions ADD COLUMN progress_interval_ms INTEGER NOT NULL DEFAULT 60000;
ALTER TABLE watch_subscriptions ADD COLUMN stall_timeout_ms INTEGER NOT NULL DEFAULT 180000;
ALTER TABLE watch_subscriptions ADD COLUMN last_progress_at_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE watch_subscriptions ADD COLUMN last_stall_at_ms INTEGER NOT NULL DEFAULT 0;
ALTER TABLE watch_subscriptions ADD COLUMN stall_alert_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE watch_subscriptions ADD COLUMN last_milestone_fp TEXT NOT NULL DEFAULT '';
ALTER TABLE watch_subscriptions ADD COLUMN last_reply_msg_id TEXT NOT NULL DEFAULT '';

-- +goose Down
-- +goose StatementBegin
SELECT 1;
-- +goose StatementEnd
