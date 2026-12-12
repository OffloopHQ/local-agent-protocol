-- +goose Up
-- Also accelerates older readers sharing the same database during hot reload.
CREATE INDEX IF NOT EXISTS idx_messages_unread_created_desc
    ON messages(created_at DESC) WHERE acked_at IS NULL;

-- An arrival cursor independent of wall clock, message IDs and VACUUM.
-- Keep only pending IDs. Old clients also write through these triggers.
CREATE TABLE mailbox_arrivals (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT NOT NULL UNIQUE
);
INSERT INTO mailbox_arrivals(message_id)
    SELECT id FROM messages WHERE acked_at IS NULL ORDER BY rowid;

-- +goose StatementBegin
CREATE TRIGGER mailbox_arrived AFTER INSERT ON messages WHEN NEW.acked_at IS NULL
BEGIN
    INSERT INTO mailbox_arrivals(message_id) VALUES (NEW.id);
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER mailbox_acknowledged AFTER UPDATE OF acked_at ON messages
WHEN OLD.acked_at IS NULL AND NEW.acked_at IS NOT NULL
BEGIN
    DELETE FROM mailbox_arrivals WHERE message_id = NEW.id;
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER mailbox_removed AFTER DELETE ON messages
BEGIN
    DELETE FROM mailbox_arrivals WHERE message_id = OLD.id;
END;
-- +goose StatementEnd

-- +goose Down
DROP TRIGGER mailbox_removed;
DROP TRIGGER mailbox_acknowledged;
DROP TRIGGER mailbox_arrived;
DROP TABLE mailbox_arrivals;
DROP INDEX IF EXISTS idx_messages_unread_created_desc;
