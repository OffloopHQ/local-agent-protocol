-- +goose Up
ALTER TABLE messages ADD COLUMN steered_turn_id TEXT NOT NULL DEFAULT '';
ALTER TABLE messages ADD COLUMN codex_queued INTEGER NOT NULL DEFAULT 0;

-- +goose Down
ALTER TABLE messages DROP COLUMN codex_queued;
ALTER TABLE messages DROP COLUMN steered_turn_id;
