package store

import "context"

// NotificationHeads reads both high-water marks in one SQLite snapshot.
// No message bodies, lifecycle payloads or session aliases are needed here.
func (s *Store) NotificationHeads(ctx context.Context) (mail, lifecycle int64, err error) {
	err = s.sqldb.QueryRowContext(ctx, `SELECT
    COALESCE((SELECT MAX(seq) FROM mailbox_arrivals), 0),
    COALESCE((SELECT MAX(seq) FROM lifecycle_events), 0)`).Scan(&mail, &lifecycle)
	return
}

// UnreadArrivals reads one page in commit order, through a fixed high-water
// mark. Acknowledgements can remove any row between reading the head and
// loading a page. Advance past those holes, never past an unread page.
func (s *Store) UnreadArrivals(ctx context.Context, after, through int64) ([]Message, int64, error) {
	const page = 100
	var batch []struct {
		Message `bun:",embed"`
		Seq     int64 `bun:"seq"`
	}
	err := s.db.NewRaw(`SELECT a.seq, m.* FROM mailbox_arrivals a
    CROSS JOIN messages m ON m.id = a.message_id
    WHERE a.seq > ? AND a.seq <= ? AND m.acked_at IS NULL
    ORDER BY a.seq LIMIT ?`, after, through, page).Scan(ctx, &batch)
	if err != nil {
		return nil, after, err
	}
	msgs := make([]Message, len(batch))
	for i := range batch {
		msgs[i] = batch[i].Message
	}
	if len(batch) == page {
		through = batch[len(batch)-1].Seq
	}
	return msgs, through, nil
}

// HasActiveEventSubscribers lets a page of notifications with no subscribers
// bypass per-event webhook lookups. Never cache a signing secret or destination.
func (s *Store) HasActiveEventSubscribers(ctx context.Context, name string, now int64) (bool, error) {
	var active bool
	err := s.sqldb.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mcp_event_subscriptions
  WHERE status = 'active' AND event_name = ? AND (expires_at_ms = 0 OR expires_at_ms > ?))`, name, now).Scan(&active)
	return active, err
}
