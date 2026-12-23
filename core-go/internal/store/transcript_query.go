package store

import (
	"context"
	"database/sql"
	"strings"
)

// GetSessionExact fetches a session strictly by exact session_uri without prefix or alias fallback.
func (s *Store) GetSessionExact(ctx context.Context, sessionURI string) (*Session, error) {
	var sess Session
	err := s.db.NewSelect().
		Model(&sess).
		Where("session_uri = ?", strings.TrimSpace(sessionURI)).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return &sess, nil
}

// ListTranscriptEventsPage reads a single seq-ordered page of transcript events without loading
// the entire session into memory. Returns (events, hasMore, maxSeq, err).
func (s *Store) ListTranscriptEventsPage(ctx context.Context, sessionURI string, fromSeq, limit int) ([]TranscriptEvent, bool, int, error) {
	sessionURI = strings.TrimSpace(sessionURI)
	if fromSeq < 1 {
		fromSeq = 1
	}
	if limit < 1 {
		limit = 10
	}
	const maxPageLimit = 10000
	if limit > maxPageLimit {
		limit = maxPageLimit
	}

	var events []TranscriptEvent
	err := s.db.NewSelect().
		Model(&events).
		Where("session_uri = ? AND seq >= ?", sessionURI, fromSeq).
		Order("seq ASC", "id ASC").
		Limit(int64(limit + 1)).
		Scan(ctx)
	if err != nil {
		return nil, false, 0, err
	}

	hasMore := false
	if len(events) > limit {
		hasMore = true
		events = events[:limit]
	}
	if events == nil {
		events = []TranscriptEvent{}
	}

	var maxSeq sql.NullInt64
	if err := s.db.NewRaw(`SELECT MAX(seq) FROM transcript_events WHERE session_uri = ?`, sessionURI).Scan(ctx, &maxSeq); err != nil {
		return nil, false, 0, err
	}
	totalMax := 0
	if maxSeq.Valid {
		totalMax = int(maxSeq.Int64)
	}
	return events, hasMore, totalMax, nil
}

// RawLineSiblingKey uniquely identifies one raw JSONL line inside a session.
type RawLineSiblingKey struct {
	RawFile   string
	RawOffset int64
}

// TranscriptLineSibling holds ordered metadata for indexed events sharing one raw JSONL line
// so full-text hydration maps multi-event lines (e.g. PLANNER_RESPONSE + tool_calls) unambiguously.
type TranscriptLineSibling struct {
	ID        int64
	Seq       int
	Role      string
	Kind      string
	ToolName  string
	RawFile   string
	RawOffset int64
	RawLen    int64
}

// ListTranscriptLineSiblings returns all indexed events sharing the given raw byte offsets
// for sessionURI, ordered by (seq ASC, id ASC).
func (s *Store) ListTranscriptLineSiblings(ctx context.Context, sessionURI string, offsets []int64) (map[RawLineSiblingKey][]TranscriptLineSibling, error) {
	out := make(map[RawLineSiblingKey][]TranscriptLineSibling)
	if len(offsets) == 0 {
		return out, nil
	}

	seen := make(map[int64]struct{}, len(offsets))
	args := make([]any, 0, len(offsets)+1)
	args = append(args, strings.TrimSpace(sessionURI))
	placeholders := make([]string, 0, len(offsets))
	for _, off := range offsets {
		if off < 0 {
			continue
		}
		if _, dup := seen[off]; dup {
			continue
		}
		seen[off] = struct{}{}
		placeholders = append(placeholders, "?")
		args = append(args, off)
	}
	if len(placeholders) == 0 {
		return out, nil
	}

	q := `SELECT id, seq, role, kind, COALESCE(tool_name, ''), raw_file, raw_offset, raw_len
		FROM transcript_events
		WHERE session_uri = ? AND raw_offset IN (` + strings.Join(placeholders, ",") + `)
		ORDER BY seq ASC, id ASC`

	rows, err := s.sqldb.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var sib TranscriptLineSibling
		if err := rows.Scan(&sib.ID, &sib.Seq, &sib.Role, &sib.Kind, &sib.ToolName, &sib.RawFile, &sib.RawOffset, &sib.RawLen); err != nil {
			return nil, err
		}
		key := RawLineSiblingKey{RawFile: strings.TrimSpace(sib.RawFile), RawOffset: sib.RawOffset}
		out[key] = append(out[key], sib)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
