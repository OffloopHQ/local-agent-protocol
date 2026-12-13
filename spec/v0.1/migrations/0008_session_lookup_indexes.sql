-- +goose Up
-- Watch workers re-read these lookups on every state.db write by any LAP process.
-- Without these indexes each read scanned every session's capabilities_json.
-- The partial-index predicates must match the store queries term for term.

-- Native alias lookup: only rows that carry a native* binding key.
CREATE INDEX IF NOT EXISTS idx_sessions_native_bound
    ON sessions(updated_at DESC) WHERE instr(capabilities_json, '"native') > 0;

-- Active child lookup: only starting or running sessions.
CREATE INDEX IF NOT EXISTS idx_sessions_active_updated
    ON sessions(updated_at DESC) WHERE status IN ('starting', 'running');

-- Latest message sent by a session (peer reply checks).
CREATE INDEX IF NOT EXISTS idx_messages_from_created
    ON messages(from_uri, created_at);

-- +goose Down
DROP INDEX IF EXISTS idx_messages_from_created;
DROP INDEX IF EXISTS idx_sessions_active_updated;
DROP INDEX IF EXISTS idx_sessions_native_bound;
