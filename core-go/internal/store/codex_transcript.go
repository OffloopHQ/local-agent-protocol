package store

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/uptrace/bun"
)

const (
	// CodexUpgradeV2SourcePrefix namespaces per-source Codex parser v2 in-place
	// upgrade progress rows in transcript_sources (source_kind = "watermark",
	// bound to the real session_uri so PurgeSessionTranscriptEventsByRawSubstr
	// cleans both rows atomically).
	CodexUpgradeV2SourcePrefix = "codex:jsonl_upgrade_v2:"

	// CodexUpgradeScanCursorSourceID persists the cross-round backfill pagination
	// cursor in transcript_sources so permanently missing/unreadable newer sources
	// cannot starve older stale sources across bounded warm sync passes.
	CodexUpgradeScanCursorSourceID = "codex:jsonl_upgrade_v2:_scan_cursor"

	transcriptEventSelectCols = `id, session_uri, COALESCE(turn_id, ''), seq, role, kind,
		COALESCE(tool_name, ''), COALESCE(files_touched, ''), COALESCE(text_snippet, ''),
		raw_file, raw_offset, raw_len, created_at`
)

// ErrCodexUpgradeConflict signals that a concurrent writer modified the Codex
// transcript_sources cursor, companion upgrade marker, or target transcript_events
// row while an in-place upgrade batch was being prepared.
var ErrCodexUpgradeConflict = errors.New("codex in-place upgrade conflict")

// CodexUpgradeSourceID returns the deterministic companion watermark source_id
// for a Codex JSONL transcript file path.
func CodexUpgradeSourceID(filePath string) string {
	return CodexUpgradeV2SourcePrefix + filePath
}

// ParseStrictOffsetCursor parses a non-negative decimal byte offset cursor.
// Never relies on SQLite implicit TEXT-to-INTEGER comparisons.
func ParseStrictOffsetCursor(raw string) (int64, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 0 {
		return 0, false
	}
	return v, true
}

// CodexStaleSource describes a Codex JSONL transcript_sources row whose indexed
// byte range [0, SourceCursor) is not yet fully covered by a valid v2 upgrade marker.
type CodexStaleSource struct {
	Source             TranscriptSource
	Marker             *TranscriptSource
	SourceCursor       int64
	ValidUpgradeOffset int64
	HasValidMarker     bool
}

// CodexEventUpgrade holds a single optimistic-concurrency-guarded in-place update
// for an existing Codex tool_call / tool_result row.
type CodexEventUpgrade struct {
	ID              int64
	SessionURI      string
	RawFile         string
	RawOffset       int64
	RawLen          int64
	OldTextSnippet  string
	OldFilesTouched string
	NewTextSnippet  string
	NewFilesTouched string
}

// CodexUpgradeCommitReq describes one atomic in-place upgrade batch.
type CodexUpgradeCommitReq struct {
	SourceID           string
	ExpectedSessionURI string
	ExpectedLocator    string
	SnapshotCursor     int64
	PrevMarker         *TranscriptSource
	NextUpgradeOffset  int64
	Updates            []CodexEventUpgrade
}

type sqlRowQueryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanTranscriptEvent(sc rowScanner) (TranscriptEvent, error) {
	var ev TranscriptEvent
	err := sc.Scan(
		&ev.ID, &ev.SessionURI, &ev.TurnID, &ev.Seq, &ev.Role, &ev.Kind,
		&ev.ToolName, &ev.FilesTouched, &ev.TextSnippet,
		&ev.RawFile, &ev.RawOffset, &ev.RawLen, &ev.CreatedAt,
	)
	return ev, err
}

func isValidCodexMarkerFor(up *TranscriptSource, sessionURI, locator string) bool {
	return up != nil &&
		up.Driver == "codex" &&
		up.SourceKind == "watermark" &&
		up.SessionURI == sessionURI &&
		up.Locator == locator
}

func newCodexUpgradeMarker(sessionURI, locator string, offset, mtimeMs int64) *TranscriptSource {
	return &TranscriptSource{
		SourceID:    CodexUpgradeSourceID(locator),
		Driver:      "codex",
		SessionURI:  sessionURI,
		SourceKind:  "watermark",
		Locator:     locator,
		CursorToken: strconv.FormatInt(offset, 10),
		MtimeMs:     mtimeMs,
	}
}

func appendSessionEventsInTx(ctx context.Context, normalized bool, tx bun.Tx, sessionURI string, events []*TranscriptEvent) error {
	if len(events) == 0 {
		return nil
	}
	seq, err := maxTranscriptSeqTx(ctx, normalized, tx, sessionURI)
	if err != nil {
		return err
	}
	for i, ev := range events {
		ev.SessionURI = sessionURI
		ev.Seq = seq + i + 1
	}
	if normalized {
		return insertTranscriptEventsNormalized(ctx, tx, events)
	}
	return insertTranscriptEvents(ctx, tx, events)
}

// queryCodexSourceAndMarker fetches both the primary codex:jsonl:<path> source and
// its companion codex:jsonl_upgrade_v2:<path> watermark in a single query.
func queryCodexSourceAndMarker(ctx context.Context, q sqlRowQueryer, filePath string) (src, up *TranscriptSource, err error) {
	srcID := "codex:jsonl:" + filePath
	upID := CodexUpgradeSourceID(filePath)

	rows, err := q.QueryContext(ctx, `
		SELECT source_id, driver, session_uri, source_kind, locator, cursor_token, mtime_ms
		FROM transcript_sources
		WHERE source_id IN (?, ?)
	`, srcID, upID)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var item TranscriptSource
		if err := rows.Scan(
			&item.SourceID, &item.Driver, &item.SessionURI, &item.SourceKind,
			&item.Locator, &item.CursorToken, &item.MtimeMs,
		); err != nil {
			return nil, nil, err
		}
		cp := item
		switch item.SourceID {
		case srcID:
			src = &cp
		case upID:
			up = &cp
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return src, up, nil
}

func validateCodexUpgradeOffset(sessionURI, filePath string, src, up *TranscriptSource) (int64, bool) {
	if src == nil || src.Driver != "codex" || src.SourceKind != "jsonl" || src.SessionURI != sessionURI || src.Locator != filePath {
		return 0, false
	}
	if !isValidCodexMarkerFor(up, sessionURI, filePath) {
		return 0, false
	}
	srcCursor, ok1 := ParseStrictOffsetCursor(src.CursorToken)
	upOffset, ok2 := ParseStrictOffsetCursor(up.CursorToken)
	if !ok1 || !ok2 || upOffset > srcCursor {
		return 0, false
	}
	return upOffset, true
}

func queryCodexUpgradeOffsetPtr(ctx context.Context, q sqlRowQueryer, sessionURI, filePath string) (*int64, error) {
	src, up, err := queryCodexSourceAndMarker(ctx, q, filePath)
	if err != nil {
		return nil, err
	}
	if off, valid := validateCodexUpgradeOffset(sessionURI, filePath, src, up); valid {
		v := off
		return &v, nil
	}
	return nil, nil
}

// CodexFallbackSourceCheck classifies a Codex JSONL file path against persisted
// transcript_sources metadata so disk_fallback cannot bypass strict verification
// on already-upgraded sources or accept files whose session_meta.id was tampered.
type CodexFallbackSourceCheck struct {
	Registered      bool
	SessionConflict bool
	UpgradedThrough *int64
}

// CheckCodexSourceForFallback inspects persisted source and v2 upgrade metadata
// by filePath first, then verifies that the registered session_uri matches the
// live disk sessionURI before returning any upgraded byte prefix.
func (s *Store) CheckCodexSourceForFallback(ctx context.Context, sessionURI, filePath string) (CodexFallbackSourceCheck, error) {
	sessionURI = strings.TrimSpace(sessionURI)
	filePath = strings.TrimSpace(filePath)
	if filePath == "" {
		return CodexFallbackSourceCheck{}, nil
	}
	src, up, err := queryCodexSourceAndMarker(ctx, s.sqldb, filePath)
	if err != nil {
		return CodexFallbackSourceCheck{}, err
	}
	var res CodexFallbackSourceCheck
	if src != nil && src.Driver == "codex" && src.SourceKind == "jsonl" && src.Locator == filePath {
		res.Registered = true
		if sessionURI == "" || src.SessionURI != sessionURI {
			res.SessionConflict = true
			return res, nil
		}
		if up != nil && up.Driver == "codex" && up.SourceKind == "watermark" && up.Locator == filePath && up.SessionURI != sessionURI {
			res.SessionConflict = true
			return res, nil
		}
		if off, valid := validateCodexUpgradeOffset(sessionURI, filePath, src, up); valid {
			v := off
			res.UpgradedThrough = &v
		}
		return res, nil
	}
	if up != nil && up.Driver == "codex" && up.SourceKind == "watermark" && up.Locator == filePath {
		res.Registered = true
		if sessionURI == "" || up.SessionURI != sessionURI {
			res.SessionConflict = true
		}
	}
	return res, nil
}

// GetCodexSourceUpgradeOffset returns the verified continuous upgraded byte offset
// for (sessionURI, filePath). Returns (0, false, nil) if the source or companion
// marker is absent, mismatched, corrupted, or points past the source cursor.
func (s *Store) GetCodexSourceUpgradeOffset(ctx context.Context, sessionURI, filePath string) (int64, bool, error) {
	sessionURI = strings.TrimSpace(sessionURI)
	filePath = strings.TrimSpace(filePath)
	if sessionURI == "" || filePath == "" {
		return 0, false, nil
	}
	offPtr, err := queryCodexUpgradeOffsetPtr(ctx, s.sqldb, sessionURI, filePath)
	if err != nil || offPtr == nil {
		return 0, false, err
	}
	return *offPtr, true, nil
}

// GetCodexUpgradeSourceState returns the current source and companion marker state
// for a single Codex JSONL filePath so callers can execute CAS in-place upgrades.
func (s *Store) GetCodexUpgradeSourceState(ctx context.Context, filePath string) (*CodexStaleSource, error) {
	src, up, err := queryCodexSourceAndMarker(ctx, s.sqldb, filePath)
	if err != nil {
		return nil, err
	}
	if src == nil || src.Driver != "codex" || src.SourceKind != "jsonl" {
		return nil, sql.ErrNoRows
	}
	return buildCodexStaleSource(*src, up), nil
}

// TranscriptPageSnapshot holds a consistent single-transaction SQLite snapshot
// of a transcript page, its line siblings, and (for Codex) per-file upgrade watermarks.
type TranscriptPageSnapshot struct {
	Events              []TranscriptEvent
	HasMore             bool
	MaxSeq              int
	Siblings            map[RawLineSiblingKey][]TranscriptLineSibling
	CodexUpgradeOffsets map[string]*int64
}

// ListTranscriptEventsPageSnapshot reads a seq-ordered page, its line siblings,
// and (for Codex) per-file upgrade watermarks inside ONE read-only SQLite snapshot
// so a concurrent in-place upgrade cannot expose mismatched old events with a new watermark.
func (s *Store) ListTranscriptEventsPageSnapshot(ctx context.Context, sessionURI, provider string, fromSeq, limit int) (*TranscriptPageSnapshot, error) {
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

	tx, err := s.sqldb.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	// Re-detect the transcript schema inside this read snapshot so a read-only
	// connection opened before a concurrent v8->v9 upgrade does not query removed
	// legacy columns once v9 commits.
	normalized, err := detectNormalizedTranscriptSchema(ctx, tx)
	if err != nil {
		return nil, err
	}

	var events []TranscriptEvent
	var maxSeq sql.NullInt64
	if !normalized {
		rows, err := tx.QueryContext(ctx, `
			SELECT `+transcriptEventSelectCols+`
			FROM transcript_events
			WHERE session_uri = ? AND seq >= ?
			ORDER BY seq ASC, id ASC
			LIMIT ?
		`, sessionURI, fromSeq, limit+1)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			ev, scanErr := scanTranscriptEvent(rows)
			if scanErr != nil {
				_ = rows.Close()
				return nil, scanErr
			}
			events = append(events, ev)
		}
		if rowsErr := rows.Err(); rowsErr != nil {
			_ = rows.Close()
			return nil, rowsErr
		}
		_ = rows.Close()
		if err := tx.QueryRowContext(ctx, `SELECT MAX(seq) FROM transcript_events WHERE session_uri = ?`, sessionURI).Scan(&maxSeq); err != nil {
			return nil, err
		}
	} else {
		refID, ok, err := lookupSessionRefID(ctx, tx, sessionURI)
		if err != nil {
			return nil, err
		}
		if ok {
			rows, err := tx.QueryContext(ctx, `
				SELECT `+normalizedTranscriptEventSelectCols+`
				FROM transcript_events te
				JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
				JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
				WHERE te.session_ref_id = ? AND te.seq >= ?
				ORDER BY te.seq ASC, te.id ASC
				LIMIT ?
			`, refID, fromSeq, limit+1)
			if err != nil {
				return nil, err
			}
			for rows.Next() {
				ev, scanErr := scanNormalizedTranscriptEvent(rows)
				if scanErr != nil {
					_ = rows.Close()
					return nil, scanErr
				}
				events = append(events, ev)
			}
			if rowsErr := rows.Err(); rowsErr != nil {
				_ = rows.Close()
				return nil, rowsErr
			}
			_ = rows.Close()
			if err := tx.QueryRowContext(ctx, `SELECT MAX(seq) FROM transcript_events WHERE session_ref_id = ?`, refID).Scan(&maxSeq); err != nil {
				return nil, err
			}
		}
	}

	hasMore := len(events) > limit
	if hasMore {
		events = events[:limit]
	}
	if events == nil {
		events = []TranscriptEvent{}
	}

	offsets := make([]int64, 0, len(events))
	for _, ev := range events {
		if strings.TrimSpace(ev.RawFile) != "" && ev.RawOffset >= 0 && ev.RawLen > 0 {
			offsets = append(offsets, ev.RawOffset)
		}
	}
	sibs, err := queryLineSiblingsOn(ctx, normalized, tx, sessionURI, offsets)
	if err != nil {
		return nil, err
	}

	var codexUpgrades map[string]*int64
	if strings.EqualFold(strings.TrimSpace(provider), "codex") && len(events) > 0 {
		codexUpgrades = make(map[string]*int64)
		for _, ev := range events {
			rf := strings.TrimSpace(ev.RawFile)
			if rf == "" {
				continue
			}
			if _, seen := codexUpgrades[rf]; seen {
				continue
			}
			offPtr, qErr := queryCodexUpgradeOffsetPtr(ctx, tx, sessionURI, rf)
			if qErr != nil {
				return nil, qErr
			}
			codexUpgrades[rf] = offPtr
		}
	}

	return &TranscriptPageSnapshot{
		Events:              events,
		HasMore:             hasMore,
		MaxSeq:              int(maxSeq.Int64),
		Siblings:            sibs,
		CodexUpgradeOffsets: codexUpgrades,
	}, nil
}

// TranscriptEventSnapshot holds a single event row, its line siblings, and its
// Codex upgrade watermark read from one consistent SQLite read snapshot.
type TranscriptEventSnapshot struct {
	Event              TranscriptEvent
	Siblings           []TranscriptLineSibling
	CodexUpgradeOffset *int64
}

func (s *Store) querySingleEventSnapshot(ctx context.Context, legacyWhere, normWhere string, args ...any) (*TranscriptEventSnapshot, error) {
	tx, err := s.sqldb.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	normalized, err := detectNormalizedTranscriptSchema(ctx, tx)
	if err != nil {
		return nil, err
	}

	var ev TranscriptEvent
	if !normalized {
		ev, err = scanTranscriptEvent(tx.QueryRowContext(ctx, `SELECT `+transcriptEventSelectCols+` FROM transcript_events WHERE `+legacyWhere, args...))
	} else {
		ev, err = scanNormalizedTranscriptEvent(tx.QueryRowContext(ctx, `
			SELECT `+normalizedTranscriptEventSelectCols+`
			FROM transcript_events te
			JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
			JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
			WHERE `+normWhere, args...))
	}
	if err != nil {
		return nil, err
	}
	sibsMap, err := queryLineSiblingsOn(ctx, normalized, tx, ev.SessionURI, []int64{ev.RawOffset})
	if err != nil {
		return nil, err
	}
	rf := strings.TrimSpace(ev.RawFile)
	var upPtr *int64
	if rf != "" {
		upPtr, err = queryCodexUpgradeOffsetPtr(ctx, tx, ev.SessionURI, rf)
		if err != nil {
			return nil, err
		}
	}
	return &TranscriptEventSnapshot{
		Event:              ev,
		Siblings:           sibsMap[RawLineSiblingKey{RawFile: rf, RawOffset: ev.RawOffset}],
		CodexUpgradeOffset: upPtr,
	}, nil
}

// GetTranscriptEventSnapshot re-reads one transcript event by ID together with its
// line siblings and Codex upgrade watermark inside a single read-only snapshot.
func (s *Store) GetTranscriptEventSnapshot(ctx context.Context, eventID int64) (*TranscriptEventSnapshot, error) {
	return s.querySingleEventSnapshot(ctx, `id = ?`, `te.id = ?`, eventID)
}

// GetCodexEventByRawOffsetSnapshot looks up an indexed Codex event at (sessionURI, rawFile, rawOffset, seq)
// together with its line siblings and Codex upgrade watermark inside one consistent snapshot.
func (s *Store) GetCodexEventByRawOffsetSnapshot(ctx context.Context, sessionURI, rawFile string, rawOffset int64, seq int) (*TranscriptEventSnapshot, error) {
	return s.querySingleEventSnapshot(
		ctx,
		`session_uri = ? AND raw_file = ? AND raw_offset = ? AND seq = ? ORDER BY id ASC LIMIT 1`,
		`sr.session_uri = ? AND pr.raw_file = ? AND te.raw_offset = ? AND te.seq = ? ORDER BY te.id ASC LIMIT 1`,
		strings.TrimSpace(sessionURI), strings.TrimSpace(rawFile), rawOffset, seq,
	)
}

func queryLineSiblingsOn(ctx context.Context, normalized bool, q sqlRowQueryer, sessionURI string, offsets []int64) (map[RawLineSiblingKey][]TranscriptLineSibling, error) {
	out := make(map[RawLineSiblingKey][]TranscriptLineSibling)
	if len(offsets) == 0 {
		return out, nil
	}
	seen := make(map[int64]struct{}, len(offsets))
	var args []any
	placeholders := make([]string, 0, len(offsets))
	if !normalized {
		args = make([]any, 0, len(offsets)+1)
		args = append(args, strings.TrimSpace(sessionURI))
	} else {
		refID, ok, err := lookupSessionRefID(ctx, q, strings.TrimSpace(sessionURI))
		if err != nil || !ok {
			return out, err
		}
		args = make([]any, 0, len(offsets)+1)
		args = append(args, refID)
	}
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
	var query string
	if !normalized {
		query = `SELECT id, seq, role, kind, COALESCE(tool_name, ''), raw_file, raw_offset, raw_len
			FROM transcript_events
			WHERE session_uri = ? AND raw_offset IN (` + strings.Join(placeholders, ",") + `)
			ORDER BY seq ASC, id ASC`
	} else {
		query = `SELECT te.id, te.seq, te.role, te.kind, COALESCE(te.tool_name, ''), pr.raw_file, te.raw_offset, te.raw_len
			FROM transcript_events te
			JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
			WHERE te.session_ref_id = ? AND te.raw_offset IN (` + strings.Join(placeholders, ",") + `)
			ORDER BY te.seq ASC, te.id ASC`
	}
	rows, err := q.QueryContext(ctx, query, args...)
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

// MatchTranscriptQuery re-verifies whether a hydrated transcript event's full v2
// text, tool name, and touched files still satisfy query using the exact same FTS5
// (with syntax sanitization) or literal-substring semantics as SearchTranscriptsRich.
func MatchTranscriptQuery(ctx context.Context, query, matchedVia, text, toolName, filesTouched string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	via := strings.ToLower(strings.TrimSpace(matchedVia))
	if via == "snippet_substr" || via == "file_substr" {
		rawNeedle := strings.Trim(strings.TrimSpace(query), `"`)
		needle := strings.ToLower(rawNeedle)
		if needle == "" {
			return false, nil
		}
		if strings.Contains(strings.ToLower(text), needle) || strings.Contains(strings.ToLower(filesTouched), needle) {
			return true, nil
		}
		return asciiLower(rawNeedle) != needle && (strings.Contains(text, needle) || strings.Contains(filesTouched, needle)), nil
	}

	memDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return false, err
	}
	defer memDB.Close()

	if _, err := memDB.ExecContext(ctx, `CREATE VIRTUAL TABLE f USING fts5(text_snippet, tool_name, files_touched)`); err != nil {
		return false, err
	}
	if _, err := memDB.ExecContext(ctx, `INSERT INTO f(text_snippet, tool_name, files_touched) VALUES (?, ?, ?)`, text, toolName, filesTouched); err != nil {
		return false, err
	}

	runMatch := func(ftsQ string) (bool, error) {
		var one int
		qErr := memDB.QueryRowContext(ctx, `SELECT 1 FROM f WHERE f MATCH ? LIMIT 1`, ftsQ).Scan(&one)
		if errors.Is(qErr, sql.ErrNoRows) {
			return false, nil
		}
		return qErr == nil, qErr
	}

	ok, err := runMatch(query)
	if err != nil && isFTS5SyntaxError(err) {
		if sanitized := sanitizeFTS5Query(query); sanitized != "" && sanitized != query {
			ok, err = runMatch(sanitized)
		}
	}
	return ok, err
}

func buildCodexStaleSource(src TranscriptSource, up *TranscriptSource) *CodexStaleSource {
	srcCursor, _ := ParseStrictOffsetCursor(src.CursorToken)
	st := &CodexStaleSource{
		Source:       src,
		Marker:       up,
		SourceCursor: srcCursor,
	}
	if isValidCodexMarkerFor(up, src.SessionURI, src.Locator) {
		if upOff, upOK := ParseStrictOffsetCursor(up.CursorToken); upOK && upOff <= srcCursor {
			st.ValidUpgradeOffset = upOff
			st.HasValidMarker = true
		}
	}
	return st
}

// ListStaleCodexUpgradeSourcesPage returns a deterministic page of Codex JSONL sources
// whose v2 upgrade progress does not match their current source cursor, ordered by
// (mtime_ms DESC, source_id ASC). Exact TEXT inequality in SQL avoids SQLite TEXT-vs-INT
// coercion bugs; Go strictly validates decimal integer offsets.
func (s *Store) ListStaleCodexUpgradeSourcesPage(ctx context.Context, afterMtimeMs int64, afterSourceID string, hasCursor bool, limit int) ([]CodexStaleSource, int64, string, bool, error) {
	if limit <= 0 {
		limit = 50
	}
	query := `
		SELECT
			ts.source_id, ts.driver, ts.session_uri, ts.source_kind, ts.locator, ts.cursor_token, ts.mtime_ms,
			up.source_id, up.driver, up.session_uri, up.source_kind, up.locator, up.cursor_token, up.mtime_ms
		FROM transcript_sources ts
		LEFT JOIN transcript_sources up
			ON up.source_id = ? || ts.locator
		WHERE ts.driver = 'codex'
			AND ts.source_kind = 'jsonl'
			AND ts.cursor_token != ''
			AND ts.cursor_token != '0'
			AND (
				up.source_id IS NULL
				OR up.driver != 'codex'
				OR up.source_kind != 'watermark'
				OR up.session_uri != ts.session_uri
				OR up.locator != ts.locator
				OR up.cursor_token != ts.cursor_token
			)`
	args := []any{CodexUpgradeV2SourcePrefix}
	if hasCursor {
		query += ` AND (ts.mtime_ms < ? OR (ts.mtime_ms = ? AND ts.source_id > ?))`
		args = append(args, afterMtimeMs, afterMtimeMs, afterSourceID)
	}
	query += ` ORDER BY ts.mtime_ms DESC, ts.source_id ASC LIMIT ?`
	args = append(args, limit+1)

	rows, err := s.sqldb.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, afterMtimeMs, afterSourceID, false, err
	}
	defer rows.Close()

	var out []CodexStaleSource
	var rawCount int
	lastMtime, lastSourceID := afterMtimeMs, afterSourceID
	hasMore := false

	for rows.Next() {
		rawCount++
		if rawCount > limit {
			hasMore = true
			break
		}
		var ts TranscriptSource
		var upID, upDrv, upURI, upKind, upLoc, upCur sql.NullString
		var upMtime sql.NullInt64
		if err := rows.Scan(
			&ts.SourceID, &ts.Driver, &ts.SessionURI, &ts.SourceKind, &ts.Locator, &ts.CursorToken, &ts.MtimeMs,
			&upID, &upDrv, &upURI, &upKind, &upLoc, &upCur, &upMtime,
		); err != nil {
			return nil, lastMtime, lastSourceID, false, err
		}
		lastMtime, lastSourceID = ts.MtimeMs, ts.SourceID

		var up *TranscriptSource
		if upID.Valid {
			up = &TranscriptSource{
				SourceID: upID.String, Driver: upDrv.String, SessionURI: upURI.String,
				SourceKind: upKind.String, Locator: upLoc.String, CursorToken: upCur.String, MtimeMs: upMtime.Int64,
			}
		}
		st := buildCodexStaleSource(ts, up)
		if st.SourceCursor <= 0 || (st.HasValidMarker && st.ValidUpgradeOffset == st.SourceCursor) {
			continue
		}
		out = append(out, *st)
	}
	if err := rows.Err(); err != nil {
		return nil, lastMtime, lastSourceID, false, err
	}
	return out, lastMtime, lastSourceID, hasMore, nil
}

// HasPendingCodexUpgrade reports whether at least one Codex JSONL transcript source
// has indexed bytes not yet covered by a valid v2 upgrade marker.
func (s *Store) HasPendingCodexUpgrade(ctx context.Context) (bool, error) {
	var afterMtime int64
	var afterID string
	hasCursor := false
	for page := 0; page < 8; page++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		items, nextMtime, nextID, hasMore, err := s.ListStaleCodexUpgradeSourcesPage(ctx, afterMtime, afterID, hasCursor, 16)
		if err != nil {
			return false, err
		}
		if len(items) > 0 {
			return true, nil
		}
		if !hasMore {
			return false, nil
		}
		afterMtime, afterID, hasCursor = nextMtime, nextID, true
	}
	return true, nil
}

// ListCodexUpgradeCandidateEvents returns existing tool_call/tool_result events
// for (sessionURI, rawFile) with raw_offset in [minOffset, maxOffset), ordered
// deterministically by (raw_offset, seq, id).
func (s *Store) ListCodexUpgradeCandidateEvents(ctx context.Context, sessionURI, rawFile string, minOffset, maxOffset int64, limit int) ([]TranscriptEvent, error) {
	if limit <= 0 {
		limit = 200
	}
	if !s.normalizedTranscripts {
		rows, err := s.sqldb.QueryContext(ctx, `
			SELECT `+transcriptEventSelectCols+`
			FROM transcript_events
			WHERE session_uri = ?
			  AND raw_file = ?
			  AND raw_offset >= ?
			  AND raw_offset < ?
			  AND kind IN ('tool_call', 'tool_result')
			ORDER BY raw_offset ASC, seq ASC, id ASC
			LIMIT ?
		`, sessionURI, rawFile, minOffset, maxOffset, limit)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var out []TranscriptEvent
		for rows.Next() {
			ev, scanErr := scanTranscriptEvent(rows)
			if scanErr != nil {
				return nil, scanErr
			}
			out = append(out, ev)
		}
		return out, rows.Err()
	}

	sid, ok, err := lookupSessionRefID(ctx, s.sqldb, sessionURI)
	if err != nil || !ok {
		return nil, err
	}
	pid, ok, err := lookupPathRefID(ctx, s.sqldb, rawFile)
	if err != nil || !ok {
		return nil, err
	}
	rows, err := s.sqldb.QueryContext(ctx, `
		SELECT `+normalizedTranscriptEventSelectCols+`
		FROM transcript_events te
		JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
		JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
		WHERE te.session_ref_id = ?
		  AND te.raw_file_ref_id = ?
		  AND te.raw_offset >= ?
		  AND te.raw_offset < ?
		  AND te.kind IN ('tool_call', 'tool_result')
		ORDER BY te.raw_offset ASC, te.seq ASC, te.id ASC
		LIMIT ?
	`, sid, pid, minOffset, maxOffset, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []TranscriptEvent
	for rows.Next() {
		ev, scanErr := scanNormalizedTranscriptEvent(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// CommitCodexInPlaceUpgradeBatch atomically verifies source identity, CAS-checks
// the companion upgrade marker, updates each target event in-place (firing existing
// transcript_events_au FTS5 triggers without changing id/seq/offsets), and advances
// the companion upgrade marker. Any mismatch rolls back the entire transaction.
func (s *Store) CommitCodexInPlaceUpgradeBatch(ctx context.Context, req CodexUpgradeCommitReq) (int, error) {
	if req.NextUpgradeOffset < 0 || req.NextUpgradeOffset > req.SnapshotCursor {
		return 0, ErrCodexUpgradeConflict
	}
	updated := 0
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var curSrc TranscriptSource
		if err := tx.NewSelect().Model(&curSrc).Where("source_id = ?", req.SourceID).Scan(ctx); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrCodexUpgradeConflict
			}
			return err
		}
		if curSrc.Driver != "codex" ||
			curSrc.SourceKind != "jsonl" ||
			curSrc.SessionURI != req.ExpectedSessionURI ||
			curSrc.Locator != req.ExpectedLocator {
			return ErrCodexUpgradeConflict
		}
		curCursor, ok := ParseStrictOffsetCursor(curSrc.CursorToken)
		if !ok || curCursor < req.SnapshotCursor {
			return ErrCodexUpgradeConflict
		}

		upID := CodexUpgradeSourceID(req.ExpectedLocator)
		var curMarker TranscriptSource
		markerErr := tx.NewSelect().Model(&curMarker).Where("source_id = ?", upID).Scan(ctx)
		if markerErr != nil && !errors.Is(markerErr, sql.ErrNoRows) {
			return markerErr
		}
		if (req.PrevMarker == nil && !errors.Is(markerErr, sql.ErrNoRows)) ||
			(req.PrevMarker != nil && (markerErr != nil || curMarker != *req.PrevMarker)) {
			return ErrCodexUpgradeConflict
		}

		for _, u := range req.Updates {
			newSnip := u.NewTextSnippet
			if len(newSnip) > 4096 {
				newSnip = newSnip[:4096]
			}
			if !s.normalizedTranscripts {
				res, execErr := tx.ExecContext(ctx, `
					UPDATE transcript_events
					SET text_snippet = ?, files_touched = ?
					WHERE id = ?
					  AND session_uri = ?
					  AND raw_file = ?
					  AND raw_offset = ?
					  AND raw_len = ?
					  AND COALESCE(text_snippet, '') = ?
					  AND COALESCE(files_touched, '') = ?
				`,
					newSnip, u.NewFilesTouched,
					u.ID, u.SessionURI, u.RawFile, u.RawOffset, u.RawLen,
					u.OldTextSnippet, u.OldFilesTouched,
				)
				if execErr != nil {
					return execErr
				}
				affected, affErr := res.RowsAffected()
				if affErr != nil {
					return affErr
				}
				if affected != 1 {
					return ErrCodexUpgradeConflict
				}
				updated++
				continue
			}

			var (
				curURI     string
				curRawFile string
				curOffset  int64
				curLen     int64
				curCodec   int
				curPlain   string
				curBlob    []byte
				curTool    string
				curFiles   string
			)
			selErr := tx.QueryRowContext(ctx, `
				SELECT sr.session_uri, pr.raw_file, te.raw_offset, te.raw_len,
				       te.snippet_codec, COALESCE(te.text_snippet, ''), te.snippet_blob,
				       COALESCE(te.tool_name, ''), COALESCE(te.files_touched, '')
				FROM transcript_events te
				JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
				JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
				WHERE te.id = ?
			`, u.ID).Scan(&curURI, &curRawFile, &curOffset, &curLen, &curCodec, &curPlain, &curBlob, &curTool, &curFiles)
			if errors.Is(selErr, sql.ErrNoRows) {
				return ErrCodexUpgradeConflict
			}
			if selErr != nil {
				return selErr
			}
			curDecoded, decErr := decodeSnippet(curCodec, curPlain, curBlob)
			if decErr != nil {
				return decErr
			}
			if curURI != u.SessionURI ||
				curRawFile != u.RawFile ||
				curOffset != u.RawOffset ||
				curLen != u.RawLen ||
				curDecoded != u.OldTextSnippet ||
				curFiles != u.OldFilesTouched {
				return ErrCodexUpgradeConflict
			}

			nextCodec := SnippetCodecPlain
			nextPlain := newSnip
			var nextBlob []byte
			if curCodec == SnippetCodecZstd {
				var encErr error
				nextCodec, nextPlain, nextBlob, encErr = encodeSnippetZstd(
					newSnip, CompressionLevelFast,
					defaultCompactMinChars, defaultCompactMinBytes, defaultCompactMinSavingsBytes,
				)
				if encErr != nil {
					return encErr
				}
			}

			if _, execErr := tx.ExecContext(ctx, `
				UPDATE transcript_events
				SET snippet_codec = ?, text_snippet = ?, snippet_blob = ?, files_touched = ?
				WHERE id = ?
			`, nextCodec, nextPlain, nextBlob, u.NewFilesTouched, u.ID); execErr != nil {
				return execErr
			}
			if _, execErr := tx.ExecContext(ctx, `DELETE FROM transcript_fts WHERE rowid = ?`, u.ID); execErr != nil {
				return execErr
			}
			if _, execErr := tx.ExecContext(ctx, `
				INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched)
				VALUES (?, ?, ?, ?)
			`, u.ID, newSnip, curTool, u.NewFilesTouched); execErr != nil {
				return execErr
			}
			updated++
		}

		return upsertTranscriptSource(ctx, tx, newCodexUpgradeMarker(
			req.ExpectedSessionURI, req.ExpectedLocator, req.NextUpgradeOffset, time.Now().UnixMilli(),
		))
	})
	if err != nil {
		return 0, err
	}
	return updated, nil
}

// ReattributeCodexSourceAtomic atomically repairs a legacy mis-attributed Codex
// forked-subagent rollout in ONE SQLite transaction: CAS-checks the existing
// (oldSessionURI, filePath, expectedOldCursor) binding, purges polluted rows from
// oldSessionURI, inserts the v2-parsed child events under next.SessionURI, updates
// codex:jsonl:<filePath>, and advances its v2 upgrade watermark. If interrupted or
// conflicted before commit, nothing is deleted and the stale source remains intact
// for subsequent retry.
func (s *Store) ReattributeCodexSourceAtomic(ctx context.Context, oldSessionURI, expectedOldCursor string, next *TranscriptSource, events []*TranscriptEvent) (int, error) {
	oldSessionURI = strings.TrimSpace(oldSessionURI)
	if oldSessionURI == "" || next == nil || strings.TrimSpace(next.Locator) == "" || strings.TrimSpace(next.SessionURI) == "" || next.SessionURI == oldSessionURI {
		return 0, ErrCodexUpgradeConflict
	}
	endOffset, endOK := ParseStrictOffsetCursor(next.CursorToken)
	if !endOK {
		return 0, errors.New("invalid next codex transcript cursor")
	}
	filePath := next.Locator
	srcID := "codex:jsonl:" + filePath
	upID := CodexUpgradeSourceID(filePath)

	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var curSrc TranscriptSource
		if err := tx.NewSelect().Model(&curSrc).Where("source_id = ?", srcID).Scan(ctx); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrCodexUpgradeConflict
			}
			return err
		}
		if curSrc.Driver != "codex" ||
			curSrc.SourceKind != "jsonl" ||
			curSrc.SessionURI != oldSessionURI ||
			curSrc.Locator != filePath ||
			curSrc.CursorToken != expectedOldCursor {
			return ErrCodexUpgradeConflict
		}

		if err := deleteTranscriptEventsBySessionAndRawFileTx(ctx, s.normalizedTranscripts, tx, oldSessionURI, filePath); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM transcript_sources WHERE source_id IN (?, ?) AND session_uri = ?`, srcID, upID, oldSessionURI); err != nil {
			return err
		}
		if err := appendSessionEventsInTx(ctx, s.normalizedTranscripts, tx, next.SessionURI, events); err != nil {
			return err
		}
		if err := upsertTranscriptSource(ctx, tx, next); err != nil {
			return err
		}
		return upsertTranscriptSource(ctx, tx, newCodexUpgradeMarker(next.SessionURI, filePath, endOffset, next.MtimeMs))
	})
	if err != nil {
		return 0, err
	}
	return len(events), nil
}

// CommitCodexTranscriptDelta commits ordered Codex JSONL events and their byte cursor
// together, and atomically advances the per-source v2 upgrade watermark ONLY when the
// write is uncontested and contiguous with an already-upgraded prefix (or a brand-new
// source starting at offset 0). If an older v1 writer concurrently inserted an earlier
// range, the upgrade watermark is left behind so the next upgrade pass repairs that gap.
func (s *Store) CommitCodexTranscriptDelta(ctx context.Context, previous, next *TranscriptSource, events []*TranscriptEvent) (int, error) {
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var current TranscriptSource
		err := tx.NewSelect().Model(&current).Where("source_id = ?", next.SourceID).Scan(ctx)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err != nil && previous != nil {
			return errors.New("transcript source disappeared during indexing")
		}

		endOffset, endOK := ParseStrictOffsetCursor(next.CursorToken)
		if !endOK {
			return errors.New("invalid next codex transcript cursor")
		}
		startOffset := int64(0)
		if previous != nil {
			var startOK bool
			startOffset, startOK = ParseStrictOffsetCursor(previous.CursorToken)
			if !startOK {
				return errors.New("invalid previous codex transcript cursor")
			}
		}

		if err == nil {
			if current.Driver != next.Driver || current.SessionURI != next.SessionURI ||
				current.SourceKind != next.SourceKind || current.Locator != next.Locator {
				return errors.New("transcript source changed during indexing")
			}
		}

		uncontested := (errors.Is(err, sql.ErrNoRows) && previous == nil) || (err == nil && previous != nil && current == *previous)
		if err == nil && !uncontested {
			offset, curOK := ParseStrictOffsetCursor(current.CursorToken)
			if !curOK {
				return errors.New("invalid concurrent transcript cursor")
			}
			if previous != nil && (offset < startOffset || endOffset < startOffset) {
				return errors.New("transcript cursor moved backwards during indexing")
			}
			if offset >= endOffset {
				events = nil
				return nil
			}
			for len(events) > 0 && events[0].RawOffset < offset {
				if events[0].RawOffset+events[0].RawLen > offset {
					return errors.New("transcript cursor splits a JSONL record")
				}
				events = events[1:]
			}
		}

		if err := appendSessionEventsInTx(ctx, s.normalizedTranscripts, tx, next.SessionURI, events); err != nil {
			return err
		}
		if err := upsertTranscriptSource(ctx, tx, next); err != nil {
			return err
		}

		// Advance the v2 upgrade watermark ONLY when we have a proven uncontested,
		// contiguous v2 prefix through endOffset.
		if uncontested && next.Driver == "codex" && next.SourceKind == "jsonl" && next.Locator != "" {
			shouldAdvance := previous == nil
			if !shouldAdvance && endOffset >= startOffset {
				var curMarker TranscriptSource
				mErr := tx.NewSelect().Model(&curMarker).Where("source_id = ?", CodexUpgradeSourceID(next.Locator)).Scan(ctx)
				if mErr == nil && isValidCodexMarkerFor(&curMarker, next.SessionURI, next.Locator) {
					if upOff, ok := ParseStrictOffsetCursor(curMarker.CursorToken); ok && upOff == startOffset {
						shouldAdvance = true
					}
				}
			}
			if shouldAdvance {
				return upsertTranscriptSource(ctx, tx, newCodexUpgradeMarker(next.SessionURI, next.Locator, endOffset, next.MtimeMs))
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return len(events), nil
}
