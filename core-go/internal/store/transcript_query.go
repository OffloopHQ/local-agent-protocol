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
	var totalMax int
	if !s.normalizedTranscripts {
		err := s.db.NewSelect().
			Model(&events).
			Where("session_uri = ? AND seq >= ?", sessionURI, fromSeq).
			Order("seq ASC", "id ASC").
			Limit(int64(limit + 1)).
			Scan(ctx)
		if err != nil {
			return nil, false, 0, err
		}
		var maxSeq sql.NullInt64
		if err := s.db.NewRaw(`SELECT MAX(seq) FROM transcript_events WHERE session_uri = ?`, sessionURI).Scan(ctx, &maxSeq); err != nil {
			return nil, false, 0, err
		}
		if maxSeq.Valid {
			totalMax = int(maxSeq.Int64)
		}
	} else {
		refID, ok, err := lookupSessionRefID(ctx, s.sqldb, sessionURI)
		if err != nil {
			return nil, false, 0, err
		}
		if !ok {
			return []TranscriptEvent{}, false, 0, nil
		}
		rows, err := s.sqldb.QueryContext(ctx, `
			SELECT `+normalizedTranscriptEventSelectCols+`
			FROM transcript_events te
			JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
			JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
			WHERE te.session_ref_id = ? AND te.seq >= ?
			ORDER BY te.seq ASC, te.id ASC
			LIMIT ?
		`, refID, fromSeq, limit+1)
		if err != nil {
			return nil, false, 0, err
		}
		for rows.Next() {
			ev, scanErr := scanNormalizedTranscriptEvent(rows)
			if scanErr != nil {
				_ = rows.Close()
				return nil, false, 0, scanErr
			}
			events = append(events, ev)
		}
		if rErr := rows.Err(); rErr != nil {
			_ = rows.Close()
			return nil, false, 0, rErr
		}
		_ = rows.Close()

		var maxSeq sql.NullInt64
		if err := s.sqldb.QueryRowContext(ctx, `SELECT MAX(seq) FROM transcript_events WHERE session_ref_id = ?`, refID).Scan(&maxSeq); err != nil {
			return nil, false, 0, err
		}
		if maxSeq.Valid {
			totalMax = int(maxSeq.Int64)
		}
	}

	hasMore := false
	if len(events) > limit {
		hasMore = true
		events = events[:limit]
	}
	if events == nil {
		events = []TranscriptEvent{}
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
	return queryLineSiblingsOn(ctx, s.normalizedTranscripts, s.sqldb, sessionURI, offsets)
}
