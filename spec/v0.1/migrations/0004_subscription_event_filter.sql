-- +goose Up
ALTER TABLE watch_subscriptions ADD COLUMN event_filter TEXT NOT NULL DEFAULT '';
ALTER TABLE watch_subscriptions ADD COLUMN task_outcome TEXT NOT NULL DEFAULT '';

-- +goose Down
SELECT 1;
