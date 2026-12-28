package store

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
	"github.com/uptrace/bun"
)

const (
	// SnippetCodecPlain indicates text_snippet stores uncompressed UTF-8 text.
	SnippetCodecPlain int = 0
	// SnippetCodecZstd indicates snippet_blob stores a single Zstd frame.
	SnippetCodecZstd int = 1

	defaultCompactHotWindowEvents = 5000
	defaultCompactMinChars        = 200
	defaultCompactMinBytes        = 512
	defaultCompactMinSavingsBytes = 32
	defaultCompactBatchSize       = 500
	maxDecodedSnippetBytes        = 1 << 20 // 1 MiB safety cap against corrupt frames
)

// CompressionLevel selects the Zstd encoder profile used when compacting cold snippets.
// Both profiles emit standard Zstd frames decoded identically by SnippetCodecZstd.
type CompressionLevel string

const (
	CompressionLevelFast    CompressionLevel = "fast"
	CompressionLevelDefault CompressionLevel = "default"
)

// ParseCompressionLevel validates a user-supplied Zstd level string.
func ParseCompressionLevel(raw string) (CompressionLevel, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(CompressionLevelFast):
		return CompressionLevelFast, nil
	case string(CompressionLevelDefault):
		return CompressionLevelDefault, nil
	default:
		return "", fmt.Errorf("invalid compression level %q (expected fast|default)", raw)
	}
}

var (
	zstdCodecOnce     sync.Once
	zstdEncFast       *zstd.Encoder
	zstdEncDefault    *zstd.Encoder
	zstdSharedDecoder *zstd.Decoder
	zstdCodecInitErr  error
)

func initZstdCodecs() error {
	zstdCodecOnce.Do(func() {
		var err error
		if zstdEncFast, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest)); err != nil {
			zstdCodecInitErr = fmt.Errorf("init zstd fast encoder: %w", err)
			return
		}
		if zstdEncDefault, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault)); err != nil {
			zstdCodecInitErr = fmt.Errorf("init zstd default encoder: %w", err)
			return
		}
		if zstdSharedDecoder, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(64<<20)); err != nil {
			zstdCodecInitErr = fmt.Errorf("init zstd decoder: %w", err)
			return
		}
	})
	return zstdCodecInitErr
}

// encodeSnippetZstd compresses plain using Zstd when it meets size and savings thresholds.
// Returns (SnippetCodecPlain, plain, nil, nil) when compression is skipped.
func encodeSnippetZstd(plain string, level CompressionLevel, minChars, minBytes, minSavings int) (int, string, []byte, error) {
	if len(plain) < minBytes || utf8.RuneCountInString(plain) < minChars {
		return SnippetCodecPlain, plain, nil, nil
	}
	if err := initZstdCodecs(); err != nil {
		return 0, "", nil, err
	}
	enc := zstdEncFast
	if level == CompressionLevelDefault {
		enc = zstdEncDefault
	}
	compressed := enc.EncodeAll([]byte(plain), make([]byte, 0, len(plain)/2))
	if len(compressed)+minSavings >= len(plain) {
		return SnippetCodecPlain, plain, nil, nil
	}
	return SnippetCodecZstd, "", compressed, nil
}

// decodeSnippet decodes a transcript_events snippet column pair according to snippet_codec.
func decodeSnippet(codec int, plain string, blob []byte) (string, error) {
	switch codec {
	case SnippetCodecPlain:
		return plain, nil
	case SnippetCodecZstd:
		if len(blob) == 0 {
			return "", errors.New("corrupt compressed transcript snippet: empty zstd blob")
		}
		if err := initZstdCodecs(); err != nil {
			return "", err
		}
		decoded, err := zstdSharedDecoder.DecodeAll(blob, nil)
		if err != nil {
			return "", fmt.Errorf("decode zstd transcript snippet: %w", err)
		}
		if len(decoded) > maxDecodedSnippetBytes {
			return "", fmt.Errorf("decoded transcript snippet exceeds safety cap (%d > %d)", len(decoded), maxDecodedSnippetBytes)
		}
		return string(decoded), nil
	default:
		return "", fmt.Errorf("unsupported transcript snippet codec %d", codec)
	}
}

// configureFreshAutoVacuum enables PRAGMA auto_vacuum=INCREMENTAL on a brand-new
// empty SQLite database (page_count == 0) before any tables are created.
func configureFreshAutoVacuum(ctx context.Context, sqldb *sql.DB) error {
	var pageCount int64
	if err := sqldb.QueryRowContext(ctx, `PRAGMA page_count`).Scan(&pageCount); err != nil {
		return fmt.Errorf("inspect sqlite page_count: %w", err)
	}
	if pageCount != 0 {
		return nil
	}
	if _, err := sqldb.ExecContext(ctx, `PRAGMA auto_vacuum=INCREMENTAL`); err != nil {
		return fmt.Errorf("enable incremental auto_vacuum: %w", err)
	}
	return nil
}

func readAutoVacuumMode(ctx context.Context, q sqlRowQueryer) (string, int, error) {
	var mode int
	if err := q.QueryRowContext(ctx, `PRAGMA auto_vacuum`).Scan(&mode); err != nil {
		return "", 0, err
	}
	switch mode {
	case 0:
		return "none", mode, nil
	case 1:
		return "full", mode, nil
	case 2:
		return "incremental", mode, nil
	default:
		return fmt.Sprintf("unknown(%d)", mode), mode, nil
	}
}

func detectNormalizedTranscriptSchema(ctx context.Context, sqldb *sql.DB) (bool, error) {
	var hasSessionRef int
	if err := sqldb.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM pragma_table_info('transcript_events') WHERE name = 'session_ref_id'`,
	).Scan(&hasSessionRef); err != nil {
		return false, err
	}
	return hasSessionRef > 0, nil
}

// NormalizedTranscriptSchema reports whether this Store uses schema v9+ normalized
// session/path references, snippet compression columns, and contentless_delete FTS5.
func (s *Store) NormalizedTranscriptSchema() bool {
	return s != nil && s.normalizedTranscripts
}

type sqlExecQueryer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func ensureRefID(ctx context.Context, q sqlExecQueryer, table, col, val string) (int64, error) {
	if _, err := q.ExecContext(ctx, fmt.Sprintf(`INSERT OR IGNORE INTO %s (%s) VALUES (?)`, table, col), val); err != nil {
		return 0, err
	}
	var id int64
	if err := q.QueryRowContext(ctx, fmt.Sprintf(`SELECT id FROM %s WHERE %s = ?`, table, col), val).Scan(&id); err != nil {
		return 0, err
	}
	return id, nil
}

func lookupRefID(ctx context.Context, q sqlRowQueryer, table, col, val string) (int64, bool, error) {
	var id int64
	err := q.QueryRowContext(ctx, fmt.Sprintf(`SELECT id FROM %s WHERE %s = ?`, table, col), val).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return id, true, nil
}

func ensureSessionRefID(ctx context.Context, q sqlExecQueryer, sessionURI string) (int64, error) {
	return ensureRefID(ctx, q, "transcript_session_refs", "session_uri", sessionURI)
}

func lookupSessionRefID(ctx context.Context, q sqlRowQueryer, sessionURI string) (int64, bool, error) {
	return lookupRefID(ctx, q, "transcript_session_refs", "session_uri", sessionURI)
}

func ensurePathRefID(ctx context.Context, q sqlExecQueryer, rawFile string) (int64, error) {
	return ensureRefID(ctx, q, "transcript_path_refs", "raw_file", rawFile)
}

func lookupPathRefID(ctx context.Context, q sqlRowQueryer, rawFile string) (int64, bool, error) {
	return lookupRefID(ctx, q, "transcript_path_refs", "raw_file", rawFile)
}

const normalizedTranscriptEventSelectCols = `
	te.id, sr.session_uri, COALESCE(te.turn_id, ''), te.seq, te.role, te.kind,
	COALESCE(te.tool_name, ''), COALESCE(te.files_touched, ''),
	te.snippet_codec, COALESCE(te.text_snippet, ''), te.snippet_blob,
	pr.raw_file, te.raw_offset, te.raw_len, te.created_at
`

func scanNormalizedTranscriptEvent(s rowScanner) (TranscriptEvent, error) {
	var ev TranscriptEvent
	var codec int
	var plain string
	var blob []byte
	if err := s.Scan(
		&ev.ID, &ev.SessionURI, &ev.TurnID, &ev.Seq, &ev.Role, &ev.Kind,
		&ev.ToolName, &ev.FilesTouched,
		&codec, &plain, &blob,
		&ev.RawFile, &ev.RawOffset, &ev.RawLen, &ev.CreatedAt,
	); err != nil {
		return TranscriptEvent{}, err
	}
	decoded, err := decodeSnippet(codec, plain, blob)
	if err != nil {
		return TranscriptEvent{}, fmt.Errorf("decode transcript event %d: %w", ev.ID, err)
	}
	ev.TextSnippet = decoded
	return ev, nil
}

func maxTranscriptSeqTx(ctx context.Context, normalized bool, q sqlRowQueryer, sessionURI string) (int, error) {
	if !normalized {
		var seq int
		if err := q.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM transcript_events WHERE session_uri = ?`, sessionURI).Scan(&seq); err != nil {
			return 0, err
		}
		return seq, nil
	}
	refID, ok, err := lookupSessionRefID(ctx, q, sessionURI)
	if err != nil || !ok {
		return 0, err
	}
	var seq int
	if err := q.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM transcript_events WHERE session_ref_id = ?`, refID).Scan(&seq); err != nil {
		return 0, err
	}
	return seq, nil
}

func insertTranscriptEventsNormalized(ctx context.Context, tx bun.Tx, events []*TranscriptEvent) error {
	if len(events) == 0 {
		return nil
	}
	now := time.Now().UnixMilli()
	sessCache := make(map[string]int64, 4)
	pathCache := make(map[string]int64, 8)

	evStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO transcript_events (
			session_ref_id, turn_id, seq, role, kind, tool_name, files_touched,
			snippet_codec, text_snippet, snippet_blob,
			raw_file_ref_id, raw_offset, raw_len, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, NULL, ?, ?, ?, ?)
	`)
	if err != nil {
		return err
	}
	defer evStmt.Close()

	evWithIDStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO transcript_events (
			id, session_ref_id, turn_id, seq, role, kind, tool_name, files_touched,
			snippet_codec, text_snippet, snippet_blob,
			raw_file_ref_id, raw_offset, raw_len, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, NULL, ?, ?, ?, ?)
	`)
	if err != nil {
		return err
	}
	defer evWithIDStmt.Close()

	ftsStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched)
		VALUES (?, ?, ?, ?)
	`)
	if err != nil {
		return err
	}
	defer ftsStmt.Close()

	for _, ev := range events {
		if len(ev.TextSnippet) > 4096 {
			ev.TextSnippet = ev.TextSnippet[:4096]
		}
		if ev.CreatedAt == 0 {
			ev.CreatedAt = now
		}
		sid, ok := sessCache[ev.SessionURI]
		if !ok {
			sid, err = ensureSessionRefID(ctx, tx, ev.SessionURI)
			if err != nil {
				return err
			}
			sessCache[ev.SessionURI] = sid
		}
		pid, ok := pathCache[ev.RawFile]
		if !ok {
			pid, err = ensurePathRefID(ctx, tx, ev.RawFile)
			if err != nil {
				return err
			}
			pathCache[ev.RawFile] = pid
		}

		if ev.ID > 0 {
			if _, err := evWithIDStmt.ExecContext(ctx,
				ev.ID, sid, ev.TurnID, ev.Seq, ev.Role, ev.Kind, ev.ToolName, ev.FilesTouched,
				ev.TextSnippet, pid, ev.RawOffset, ev.RawLen, ev.CreatedAt,
			); err != nil {
				return err
			}
		} else {
			res, err := evStmt.ExecContext(ctx,
				sid, ev.TurnID, ev.Seq, ev.Role, ev.Kind, ev.ToolName, ev.FilesTouched,
				ev.TextSnippet, pid, ev.RawOffset, ev.RawLen, ev.CreatedAt,
			)
			if err != nil {
				return err
			}
			id, err := res.LastInsertId()
			if err != nil {
				return err
			}
			ev.ID = id
		}

		if _, err := ftsStmt.ExecContext(ctx, ev.ID, ev.TextSnippet, ev.ToolName, ev.FilesTouched); err != nil {
			return err
		}
	}
	return nil
}

// deleteTranscriptEventIDsTx removes the given event IDs from both transcript_fts
// (via contentless_delete=1 without decompressing old text) and transcript_events
// atomically within the caller's write transaction.
func deleteTranscriptEventIDsTx(ctx context.Context, q sqlExecQueryer, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	const chunkSize = 400
	for i := 0; i < len(ids); i += chunkSize {
		chunk := ids[i:min(i+chunkSize, len(ids))]
		placeholders := make([]string, len(chunk))
		args := make([]any, len(chunk))
		for j, id := range chunk {
			placeholders[j] = "?"
			args[j] = id
		}
		inClause := strings.Join(placeholders, ",")
		if _, err := q.ExecContext(ctx, `DELETE FROM transcript_fts WHERE rowid IN (`+inClause+`)`, args...); err != nil {
			return err
		}
		if _, err := q.ExecContext(ctx, `DELETE FROM transcript_events WHERE id IN (`+inClause+`)`, args...); err != nil {
			return err
		}
	}
	return nil
}

func collectEventIDs(ctx context.Context, q sqlRowQueryer, query string, args ...any) ([]int64, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func deleteTranscriptEventsBySessionURIsTx(ctx context.Context, normalized bool, q sqlExecQueryer, uris []string) error {
	if len(uris) == 0 {
		return nil
	}
	placeholders := make([]string, len(uris))
	args := make([]any, len(uris))
	for i, u := range uris {
		placeholders[i] = "?"
		args[i] = u
	}
	inClause := strings.Join(placeholders, ",")
	if !normalized {
		_, err := q.ExecContext(ctx, `DELETE FROM transcript_events WHERE session_uri IN (`+inClause+`)`, args...)
		return err
	}
	ids, err := collectEventIDs(ctx, q, `
		SELECT te.id
		FROM transcript_events te
		JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
		WHERE sr.session_uri IN (`+inClause+`)
	`, args...)
	if err != nil {
		return err
	}
	return deleteTranscriptEventIDsTx(ctx, q, ids)
}

func deleteTranscriptEventsBySessionAndRawFileTx(ctx context.Context, normalized bool, q sqlExecQueryer, sessionURI, rawFile string) error {
	if !normalized {
		_, err := q.ExecContext(ctx, `DELETE FROM transcript_events WHERE session_uri = ? AND raw_file = ?`, sessionURI, rawFile)
		return err
	}
	sid, ok, err := lookupSessionRefID(ctx, q, sessionURI)
	if err != nil || !ok {
		return err
	}
	pid, ok, err := lookupPathRefID(ctx, q, rawFile)
	if err != nil || !ok {
		return err
	}
	ids, err := collectEventIDs(ctx, q, `SELECT id FROM transcript_events WHERE session_ref_id = ? AND raw_file_ref_id = ?`, sid, pid)
	if err != nil {
		return err
	}
	return deleteTranscriptEventIDsTx(ctx, q, ids)
}

func deleteTranscriptEventsBySessionAndRawSubstrTx(ctx context.Context, normalized bool, q sqlExecQueryer, sessionURI, likePattern string) error {
	if !normalized {
		_, err := q.ExecContext(ctx, `DELETE FROM transcript_events WHERE session_uri = ? AND COALESCE(raw_file, '') LIKE ? ESCAPE '\'`, sessionURI, likePattern)
		return err
	}
	sid, ok, err := lookupSessionRefID(ctx, q, sessionURI)
	if err != nil || !ok {
		return err
	}
	ids, err := collectEventIDs(ctx, q, `
		SELECT te.id
		FROM transcript_events te
		JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
		WHERE te.session_ref_id = ? AND COALESCE(pr.raw_file, '') LIKE ? ESCAPE '\'
	`, sid, likePattern)
	if err != nil {
		return err
	}
	return deleteTranscriptEventIDsTx(ctx, q, ids)
}

// CompactOpts controls resumable batched cold-snippet compression and space reclamation.
type CompactOpts struct {
	// HotWindowEvents keeps the latest N events (by id DESC) uncompressed.
	// Defaults to 5000 when 0; negative disables the hot window (compress all eligible rows).
	HotWindowEvents int
	// Level chooses the Zstd encoder profile ("fast" or "default"). Defaults to "fast".
	Level CompressionLevel
	// MinChars / MinBytes / MinSavingsBytes gate per-row compression eligibility.
	MinChars        int
	MinBytes        int
	MinSavingsBytes int
	// BatchSize is the number of candidate rows processed per SQLite write transaction (default 500).
	BatchSize int
	// MaxRows caps total candidate rows examined in this invocation (0 = unlimited).
	MaxRows int
	// Budget caps total wall-clock execution time for resumable runs (0 = unlimited).
	Budget time.Duration
	// AfterID resumes scanning strictly after this event ID (0 starts from beginning unless Resume is true).
	AfterID int64
	// Resume loads/saves the durable scan cursor in transcript_storage_meta so repeated
	// bounded runs advance past skipped/CAS-conflicted rows and reset to 0 on sweep completion.
	Resume bool
	// DryRun computes eligible rows and estimated byte savings without modifying state.db.
	DryRun bool
	// IncrementalVacuum runs PRAGMA incremental_vacuum after compaction when auto_vacuum=INCREMENTAL.
	IncrementalVacuum bool
	// IncrementalVacuumPages bounds pages reclaimed per call (0 = reclaim all freelist pages).
	IncrementalVacuumPages int
	// EnableIncrementalVacuum runs PRAGMA auto_vacuum=INCREMENTAL + VACUUM once on legacy-upgraded DBs
	// whose auto_vacuum mode is still "none". Incompatible with Budget > 0 (full VACUUM is unbounded).
	EnableIncrementalVacuum bool
	// FullVacuum runs WAL checkpoint + full VACUUM after compaction to eliminate B-tree slack.
	// Incompatible with Budget > 0 (full VACUUM is an exclusive offline maintenance operation).
	FullVacuum bool
}

// DefaultCompactOpts returns conservative defaults for resumable cold-snippet compaction.
func DefaultCompactOpts() CompactOpts {
	return CompactOpts{
		HotWindowEvents:   defaultCompactHotWindowEvents,
		Level:             CompressionLevelFast,
		MinChars:          defaultCompactMinChars,
		MinBytes:          defaultCompactMinBytes,
		MinSavingsBytes:   defaultCompactMinSavingsBytes,
		BatchSize:         defaultCompactBatchSize,
		Resume:            true,
		IncrementalVacuum: true,
	}
}

// CompactReport summarizes a cold-snippet compaction run.
type CompactReport struct {
	DryRun              bool             `json:"dryRun"`
	Level               CompressionLevel `json:"level"`
	HotWindowEvents     int              `json:"hotWindowEvents"`
	HotCutoffID         int64            `json:"hotCutoffId"`
	StartAfterID        int64            `json:"startAfterId"`
	NextAfterID         int64            `json:"nextAfterId"`
	RowsScanned         int              `json:"rowsScanned"`
	RowsCompressed      int              `json:"rowsCompressed"`
	RowsSkipped         int              `json:"rowsSkipped"`
	RowsCASSkipped      int              `json:"rowsCasSkipped,omitempty"`
	Batches             int              `json:"batches"`
	HasMore             bool             `json:"hasMore"`
	LockBusyStopped     bool             `json:"lockBusyStopped,omitempty"`
	OriginalBytes       int64            `json:"originalBytes"`
	CompressedBytes     int64            `json:"compressedBytes"`
	AutoVacuumMode      string           `json:"autoVacuumMode"`
	IncrementalVacuumed bool             `json:"incrementalVacuumed"`
	Vacuumed            bool             `json:"vacuumed"`
	FreelistPagesBefore int64            `json:"freelistPagesBefore"`
	FreelistPagesAfter  int64            `json:"freelistPagesAfter"`
	DBBytesBefore       int64            `json:"dbBytesBefore"`
	DBBytesAfter        int64            `json:"dbBytesAfter"`
	WALBytesBefore      int64            `json:"walBytesBefore"`
	WALBytesAfter       int64            `json:"walBytesAfter"`
	DurationMs          int64            `json:"durationMs"`
}

const (
	compactCursorMetaKey            = "compact_after_id"
	autoCompactLastCompletedMetaKey = "auto_compact_last_completed_ms"
	autoCompactDisableEnvKey        = "LAP_DISABLE_AUTO_COMPACT"

	defaultAutoCompactBudget      = 25 * time.Millisecond
	defaultAutoCompactCooldown    = 15 * time.Minute
	defaultAutoCompactMaxRows     = 50
	defaultAutoCompactBatchSize   = 50
	defaultAutoCompactVacuumPages = 64
	autoCompactFreelistKeepGoing  = 512
	budgetedIncVacuumMinFreelist  = 256
)

var (
	compactBatchHookMu   sync.RWMutex
	compactBatchTestHook func()
)

// SetCompactBatchTestHookForTesting installs a thread-safe hook invoked when
// CompactTranscriptSnippets enters a batch write, returning a restore function.
func SetCompactBatchTestHookForTesting(fn func()) func() {
	compactBatchHookMu.Lock()
	prev := compactBatchTestHook
	compactBatchTestHook = fn
	compactBatchHookMu.Unlock()
	return func() {
		compactBatchHookMu.Lock()
		compactBatchTestHook = prev
		compactBatchHookMu.Unlock()
	}
}

func runCompactBatchTestHook() {
	compactBatchHookMu.RLock()
	fn := compactBatchTestHook
	compactBatchHookMu.RUnlock()
	if fn != nil {
		fn()
	}
}

// AutoCompactOpts controls automatic, time-bounded background cold-snippet compaction.
type AutoCompactOpts struct {
	// Budget caps wall-clock time per invocation (defaults to 25ms when <= 0).
	Budget time.Duration
	// Cooldown skips scanning for this duration after a full cold sweep completes
	// (0 disables cooldown, e.g. for explicit maintenance passes).
	Cooldown time.Duration
	// HotWindowEvents keeps the latest N events uncompressed (0 defaults to 5000).
	HotWindowEvents int
	// MaxRows caps total primary-key rows examined per pass (0 = unlimited, bounded by Budget).
	MaxRows int
	// BatchSize is the per-transaction PK page size (0 defaults to 50).
	BatchSize int
	// IncrementalVacuumPages caps pages reclaimed per pass when auto_vacuum=INCREMENTAL (0 defaults to 64).
	IncrementalVacuumPages int
	// Now overrides time.Now for deterministic tests.
	Now func() time.Time
}

// DefaultAutoCompactOpts returns ultra-light foreground defaults for automatic cold compaction
// on interactive search paths (at most 50 PK rows / 25ms budget / 64 vacuum pages per call).
func DefaultAutoCompactOpts() AutoCompactOpts {
	return AutoCompactOpts{
		Budget:                 defaultAutoCompactBudget,
		Cooldown:               defaultAutoCompactCooldown,
		HotWindowEvents:        defaultCompactHotWindowEvents,
		MaxRows:                defaultAutoCompactMaxRows,
		BatchSize:              defaultAutoCompactBatchSize,
		IncrementalVacuumPages: defaultAutoCompactVacuumPages,
	}
}

func isAutoCompactDisabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(autoCompactDisableEnvKey))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

type busyTimeoutGuard struct {
	conn        *sql.Conn
	origBusyMs  int
	hasOrigBusy bool
}

func newBusyTimeoutGuard(ctx context.Context, conn *sql.Conn) *busyTimeoutGuard {
	g := &busyTimeoutGuard{conn: conn}
	if err := conn.QueryRowContext(ctx, `PRAGMA busy_timeout`).Scan(&g.origBusyMs); err == nil {
		g.hasOrigBusy = true
	}
	return g
}

func (g *busyTimeoutGuard) restore() {
	if g != nil && g.hasOrigBusy {
		_, _ = g.conn.ExecContext(context.Background(), fmt.Sprintf(`PRAGMA busy_timeout=%d`, g.origBusyMs))
	}
}

func (g *busyTimeoutGuard) set(ctx context.Context, d time.Duration) {
	if g == nil {
		return
	}
	ms := int(d.Milliseconds())
	if ms < 1 {
		ms = 1
	}
	if g.hasOrigBusy && g.origBusyMs > 0 && ms > g.origBusyMs {
		ms = g.origBusyMs
	}
	_, _ = g.conn.ExecContext(ctx, fmt.Sprintf(`PRAGMA busy_timeout=%d`, ms))
}

func readMetaInt64(ctx context.Context, q sqlRowQueryer, key string) (int64, error) {
	var raw string
	err := q.QueryRowContext(ctx, `SELECT value FROM transcript_storage_meta WHERE key = ?`, key).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	v, parseErr := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if parseErr != nil || v < 0 {
		return 0, nil
	}
	return v, nil
}

func writeMetaInt64(ctx context.Context, q sqlExecQueryer, key string, val int64) error {
	if val < 0 {
		val = 0
	}
	_, err := q.ExecContext(ctx, `
		INSERT INTO transcript_storage_meta (key, value) VALUES (?, ?)
		ON CONFLICT(key) DO UPDATE SET value = excluded.value
	`, key, strconv.FormatInt(val, 10))
	return err
}

func readCompactCursor(ctx context.Context, q sqlRowQueryer) (int64, error) {
	return readMetaInt64(ctx, q, compactCursorMetaKey)
}

func writeCompactCursor(ctx context.Context, q sqlExecQueryer, afterID int64) error {
	return writeMetaInt64(ctx, q, compactCursorMetaKey, afterID)
}

func readAutoCompactLastCompletedMs(ctx context.Context, q sqlRowQueryer) (int64, error) {
	return readMetaInt64(ctx, q, autoCompactLastCompletedMetaKey)
}

// probeHotWindowCutoff computes the exclusive upper bound ID for cold rows outside
// the newest hotWindow events. Returns (cutoffID, hasColdRegion, err).
// Uses LIMIT 2 OFFSET (hotWindow - 1) so <= hotWindow rows (including exact 5,000)
// report hasColdRegion=false and cutoffID=0.
func probeHotWindowCutoff(ctx context.Context, q sqlExecQueryer, hotWindow int) (int64, bool, error) {
	if hotWindow < 0 {
		return 1<<62 - 1, true, nil
	}
	rows, err := q.QueryContext(ctx, `SELECT id FROM transcript_events ORDER BY id DESC LIMIT 2 OFFSET ?`, hotWindow-1)
	if err != nil {
		return 0, false, err
	}
	var ids []int64
	for rows.Next() {
		var cid int64
		if scanErr := rows.Scan(&cid); scanErr != nil {
			_ = rows.Close()
			return 0, false, scanErr
		}
		ids = append(ids, cid)
	}
	rErr := rows.Err()
	_ = rows.Close()
	if rErr != nil {
		return 0, false, rErr
	}
	if len(ids) < 2 {
		return 0, false, nil
	}
	return ids[0], true, nil
}

func writeAutoCompactLastCompletedMsBounded(ctx context.Context, sqldb *sql.DB, nowMs int64, busyBudget time.Duration) error {
	conn, err := sqldb.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	guard := newBusyTimeoutGuard(ctx, conn)
	defer guard.restore()
	guard.set(ctx, busyBudget)

	err = writeMetaInt64(ctx, conn, autoCompactLastCompletedMetaKey, nowMs)
	if err != nil && ctx.Err() == nil && isSQLiteBusyErr(err) {
		return nil
	}
	return err
}

// MaybeAutoCompactTranscripts runs a single time-bounded, resumable cold-snippet compaction
// pass when the database uses the normalized transcript schema and is not within its
// post-sweep cooldown window.
//
// Invariants:
//   - Returns (nil, false, nil) immediately when disabled via LAP_DISABLE_AUTO_COMPACT=1,
//     when on a legacy pre-compression schema, when opened read-only (query_only=1),
//     when another compaction pass already holds the independent non-blocking compact.lock,
//     or when caught up inside Cooldown (O(1) read, zero writes).
//   - Never waits for Cooldown while a multi-pass drain (compact_after_id > 0) or incremental
//     freelist reclamation backlog is still making progress.
//   - Performs strictly zero writes on small databases (<= HotWindowEvents, including exact
//     HotWindowEvents rows with freelist pages) so external write locks never stall it.
func (s *Store) MaybeAutoCompactTranscripts(ctx context.Context, opts AutoCompactOpts) (*CompactReport, bool, error) {
	if !s.normalizedTranscripts || ctx.Err() != nil || isAutoCompactDisabled() {
		return nil, false, nil
	}
	var queryOnly int
	if err := s.sqldb.QueryRowContext(ctx, `PRAGMA query_only`).Scan(&queryOnly); err == nil && queryOnly != 0 {
		return nil, false, nil
	}
	if opts.Budget <= 0 {
		opts.Budget = defaultAutoCompactBudget
	}
	if opts.Cooldown < 0 {
		opts.Cooldown = 0
	}
	if opts.HotWindowEvents == 0 {
		opts.HotWindowEvents = defaultCompactHotWindowEvents
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = defaultAutoCompactBatchSize
	}
	if opts.IncrementalVacuumPages <= 0 {
		opts.IncrementalVacuumPages = defaultAutoCompactVacuumPages
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	// Fast read-only pre-checks before creating/acquiring compact.lock so caught-up DBs
	// and small DBs (<= HotWindowEvents, including exact 5,000 rows) perform strictly
	// zero writes and never create lock files.
	cursor, err := readCompactCursor(ctx, s.sqldb)
	if err != nil {
		return nil, false, fmt.Errorf("read auto-compact cursor: %w", err)
	}
	if cursor == 0 && opts.Cooldown > 0 {
		lastMs, err := readAutoCompactLastCompletedMs(ctx, s.sqldb)
		if err != nil {
			return nil, false, fmt.Errorf("read auto-compact cooldown: %w", err)
		}
		nowMs := nowFn().UnixMilli()
		if lastMs > 0 && nowMs >= lastMs && nowMs-lastMs < opts.Cooldown.Milliseconds() {
			return nil, false, nil
		}
	}
	var precomputedCutoff int64
	hasPrecomputedCutoff := false
	if opts.HotWindowEvents > 0 {
		cutoff, hasCold, err := probeHotWindowCutoff(ctx, s.sqldb, opts.HotWindowEvents)
		if err != nil {
			return nil, false, fmt.Errorf("probe auto-compact hot window: %w", err)
		}
		if !hasCold && cursor == 0 {
			return nil, false, nil
		}
		if hasCold {
			precomputedCutoff = cutoff
			hasPrecomputedCutoff = true
		}
	}

	releaseLock, acquired := tryAcquireCompactLock(s.dbPath)
	if !acquired {
		return nil, false, nil
	}
	defer releaseLock()

	start := time.Now()
	rep, err := s.compactTranscriptSnippetsInternal(ctx, CompactOpts{
		HotWindowEvents:        opts.HotWindowEvents,
		Level:                  CompressionLevelFast,
		BatchSize:              opts.BatchSize,
		MaxRows:                opts.MaxRows,
		Budget:                 opts.Budget,
		Resume:                 true,
		IncrementalVacuum:      true,
		IncrementalVacuumPages: opts.IncrementalVacuumPages,
	}, precomputedCutoff, hasPrecomputedCutoff)
	if err != nil {
		return rep, true, err
	}

	if rep.HotCutoffID != 0 && !rep.HasMore && !rep.LockBusyStopped {
		moreVacuumNeeded := rep.AutoVacuumMode == "incremental" &&
			rep.FreelistPagesAfter >= autoCompactFreelistKeepGoing &&
			(!rep.IncrementalVacuumed || rep.FreelistPagesAfter < rep.FreelistPagesBefore)
		if !moreVacuumNeeded {
			rem := opts.Budget - time.Since(start)
			if rem < 10*time.Millisecond {
				rem = 10 * time.Millisecond
			}
			_ = writeAutoCompactLastCompletedMsBounded(ctx, s.sqldb, nowFn().UnixMilli(), rem)
		}
	}
	return rep, true, nil
}

// DecompressAllTranscriptSnippets restores all compressed transcript snippets back to
// plaintext (snippet_codec=0, snippet_blob=NULL) in place in bounded transactions without
// touching transcript_fts. Each row update uses CAS on (snippet_codec, snippet_blob) so
// concurrent updates (e.g. Codex v2 in-place upgrades) are never overwritten; conflicted
// rows are retried on a follow-up pass, and an error is returned if any compressed row
// remains. This is a standalone maintenance utility; schema downgrade decodes compressed
// rows directly inside a single atomic transaction without calling this first.
func (s *Store) DecompressAllTranscriptSnippets(ctx context.Context, batchSize int) (int, error) {
	if !s.normalizedTranscripts {
		return 0, nil
	}
	if batchSize <= 0 {
		batchSize = defaultCompactBatchSize
	}
	const maxPasses = 3
	total := 0
	for pass := 0; pass < maxPasses; pass++ {
		var lastID int64
		hasLastID := false
		casConflicts := 0
		for {
			if err := ctx.Err(); err != nil {
				return total, err
			}
			var rows *sql.Rows
			var err error
			if !hasLastID {
				rows, err = s.sqldb.QueryContext(ctx, `
					SELECT id, snippet_codec, COALESCE(text_snippet, ''), snippet_blob
					FROM transcript_events
					WHERE snippet_codec != 0
					ORDER BY id ASC
					LIMIT ?
				`, batchSize)
			} else {
				rows, err = s.sqldb.QueryContext(ctx, `
					SELECT id, snippet_codec, COALESCE(text_snippet, ''), snippet_blob
					FROM transcript_events
					WHERE id > ? AND snippet_codec != 0
					ORDER BY id ASC
					LIMIT ?
				`, lastID, batchSize)
			}
			if err != nil {
				return total, err
			}
			type item struct {
				id      int64
				codec   int
				oldBlob []byte
				decoded string
			}
			batch := make([]item, 0, batchSize)
			for rows.Next() {
				var id int64
				var codec int
				var plain string
				var blob []byte
				if scanErr := rows.Scan(&id, &codec, &plain, &blob); scanErr != nil {
					_ = rows.Close()
					return total, scanErr
				}
				decoded, decErr := decodeSnippet(codec, plain, blob)
				if decErr != nil {
					_ = rows.Close()
					return total, fmt.Errorf("decode event %d: %w", id, decErr)
				}
				blobCopy := append([]byte(nil), blob...)
				batch = append(batch, item{id: id, codec: codec, oldBlob: blobCopy, decoded: decoded})
			}
			if rErr := rows.Err(); rErr != nil {
				_ = rows.Close()
				return total, rErr
			}
			_ = rows.Close()
			if len(batch) == 0 {
				break
			}
			lastID = batch[len(batch)-1].id
			hasLastID = true

			err = s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
				stmt, err := tx.PrepareContext(ctx, `
					UPDATE transcript_events
					SET snippet_codec = 0, text_snippet = ?, snippet_blob = NULL
					WHERE id = ? AND snippet_codec = ? AND snippet_blob = ?
				`)
				if err != nil {
					return err
				}
				defer stmt.Close()
				for _, it := range batch {
					res, err := stmt.ExecContext(ctx, it.decoded, it.id, it.codec, it.oldBlob)
					if err != nil {
						return err
					}
					if aff, _ := res.RowsAffected(); aff == 1 {
						total++
					} else {
						casConflicts++
					}
				}
				return nil
			})
			if err != nil {
				return total, err
			}
			if len(batch) < batchSize {
				break
			}
		}
		if casConflicts == 0 {
			break
		}
	}

	var remaining int
	if err := s.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec != 0`).Scan(&remaining); err != nil {
		return total, err
	}
	if remaining > 0 {
		return total, fmt.Errorf("decompress incomplete: %d compressed rows remain after concurrent modifications", remaining)
	}
	if err := writeCompactCursor(ctx, s.sqldb, 0); err != nil {
		return total, err
	}
	_, _ = s.sqldb.ExecContext(ctx, `DELETE FROM transcript_storage_meta WHERE key = ?`, autoCompactLastCompletedMetaKey)
	return total, nil
}

// CompactTranscriptSnippets performs resumable, idempotent, zero-FTS-write physical
// compression of cold plaintext transcript snippets using Zstd.
// Each row update uses CAS on (snippet_codec=0, text_snippet) so concurrent logical
// updates (e.g. Codex v2 in-place upgrades) are never overwritten.
func (s *Store) CompactTranscriptSnippets(ctx context.Context, opts CompactOpts) (*CompactReport, error) {
	return s.compactTranscriptSnippetsInternal(ctx, opts, 0, false)
}

func (s *Store) compactTranscriptSnippetsInternal(ctx context.Context, opts CompactOpts, precomputedCutoff int64, hasPrecomputedCutoff bool) (*CompactReport, error) {
	if !s.normalizedTranscripts {
		return nil, errors.New("transcript compaction requires schema v9+")
	}
	if opts.Budget > 0 && (opts.FullVacuum || opts.EnableIncrementalVacuum) {
		return nil, errors.New("FullVacuum and EnableIncrementalVacuum cannot be combined with a finite Budget; run them in an unbounded maintenance window (Budget=0)")
	}
	level, err := ParseCompressionLevel(string(opts.Level))
	if err != nil {
		return nil, err
	}
	if opts.HotWindowEvents == 0 {
		opts.HotWindowEvents = defaultCompactHotWindowEvents
	}
	if opts.MinChars <= 0 {
		opts.MinChars = defaultCompactMinChars
	}
	if opts.MinBytes <= 0 {
		opts.MinBytes = defaultCompactMinBytes
	}
	if opts.MinSavingsBytes <= 0 {
		opts.MinSavingsBytes = defaultCompactMinSavingsBytes
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = defaultCompactBatchSize
	}

	// Warm the process-wide Zstd encoder/decoder once before starting the budget clock
	// so one-time codec allocation does not eat into a tight foreground compaction budget.
	if !opts.DryRun {
		if err := initZstdCodecs(); err != nil {
			return nil, err
		}
	}
	start := time.Now()
	// Pin a single *sql.Conn for the entire compaction pass so PRAGMA busy_timeout
	// changes stay scoped to this connection, never trigger connection churn / DSN
	// re-initialization under lock contention, and are always cleanly restored.
	conn, err := s.sqldb.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire sqlite conn: %w", err)
	}
	defer conn.Close()

	avName, avMode, err := readAutoVacuumMode(ctx, conn)
	if err != nil {
		return nil, fmt.Errorf("read auto_vacuum mode: %w", err)
	}
	var freeBefore int64
	_ = conn.QueryRowContext(ctx, `PRAGMA freelist_count`).Scan(&freeBefore)

	rep := &CompactReport{
		DryRun:              opts.DryRun,
		Level:               level,
		HotWindowEvents:     opts.HotWindowEvents,
		AutoVacuumMode:      avName,
		FreelistPagesBefore: freeBefore,
		DBBytesBefore:       fileSizeOrZero(s.dbPath),
		WALBytesBefore:      fileSizeOrZero(s.dbPath + "-wal"),
	}

	// Cap PRAGMA busy_timeout on this pinned connection when running under a finite
	// Budget so an external BEGIN IMMEDIATE writer cannot stall for the store's default
	// 10s busy_timeout. Rely on SQLite's busy_timeout (not a short per-tx context deadline)
	// so SQLITE_BUSY returns cleanly without database/sql discarding the connection.
	var busyGuard *busyTimeoutGuard
	if !opts.DryRun && opts.Budget > 0 {
		busyGuard = newBusyTimeoutGuard(ctx, conn)
		defer busyGuard.restore()
	}
	setRemainingBusyTimeout := func() bool {
		if opts.Budget <= 0 {
			return true
		}
		rem := opts.Budget - time.Since(start)
		if rem <= 0 {
			return false
		}
		busyGuard.set(ctx, rem)
		return true
	}

	var hotCutoffID int64
	hasColdRegion := false
	if hasPrecomputedCutoff {
		hotCutoffID = precomputedCutoff
		hasColdRegion = true
	} else {
		var cutErr error
		hotCutoffID, hasColdRegion, cutErr = probeHotWindowCutoff(ctx, conn, opts.HotWindowEvents)
		if cutErr != nil {
			return nil, fmt.Errorf("compute hot window cutoff: %w", cutErr)
		}
	}
	rep.HotCutoffID = hotCutoffID

	var persistedCursor int64
	if opts.Resume {
		saved, curErr := readCompactCursor(ctx, conn)
		if curErr != nil {
			return nil, fmt.Errorf("read compact cursor: %w", curErr)
		}
		persistedCursor = saved
	}

	resetPersistedCursorIfNonZero := func() error {
		if opts.DryRun || !opts.Resume || persistedCursor == 0 {
			return nil
		}
		if !setRemainingBusyTimeout() {
			rep.LockBusyStopped = true
			return nil
		}
		if err := writeCompactCursor(ctx, conn, 0); err != nil {
			if opts.Budget > 0 && ctx.Err() == nil && isSQLiteBusyErr(err) {
				rep.LockBusyStopped = true
				return nil
			}
			return fmt.Errorf("reset compact cursor: %w", err)
		}
		persistedCursor = 0
		return nil
	}

	lastID := opts.AfterID
	if lastID <= 0 && opts.Resume {
		if persistedCursor > 0 && persistedCursor < hotCutoffID {
			lastID = persistedCursor
		} else if persistedCursor > 0 && persistedCursor >= hotCutoffID {
			if err := resetPersistedCursorIfNonZero(); err != nil {
				return rep, err
			}
			if rep.LockBusyStopped {
				rep.NextAfterID = persistedCursor
				rep.DurationMs = time.Since(start).Milliseconds()
				return rep, nil
			}
		}
	}
	rep.StartAfterID = lastID

	stoppedByBudgetOrCap := false
	for hasColdRegion {
		if err := ctx.Err(); err != nil {
			return rep, err
		}
		if opts.Budget > 0 && time.Since(start) >= opts.Budget {
			stoppedByBudgetOrCap = true
			break
		}
		limit := opts.BatchSize
		if opts.MaxRows > 0 {
			remaining := opts.MaxRows - rep.RowsScanned
			if remaining <= 0 {
				stoppedByBudgetOrCap = true
				break
			}
			if limit > remaining {
				limit = remaining
			}
		}

		// Strictly bounded primary-key slice (O(limit) B-tree seek/scan regardless of
		// table size or candidate sparsity; never performs an unbounded filtered table scan).
		prevLastID := lastID
		rows, err := conn.QueryContext(ctx, `
			SELECT id, snippet_codec, COALESCE(text_snippet, '')
			FROM transcript_events
			WHERE id > ? AND id < ?
			ORDER BY id ASC
			LIMIT ?
		`, lastID, hotCutoffID, limit)
		if err != nil {
			return rep, fmt.Errorf("select compact page: %w", err)
		}
		type pageRow struct {
			id    int64
			codec int
			text  string
		}
		batch := make([]pageRow, 0, limit)
		for rows.Next() {
			var r pageRow
			if scanErr := rows.Scan(&r.id, &r.codec, &r.text); scanErr != nil {
				_ = rows.Close()
				return rep, scanErr
			}
			batch = append(batch, r)
		}
		if rErr := rows.Err(); rErr != nil {
			_ = rows.Close()
			return rep, rErr
		}
		_ = rows.Close()

		if len(batch) == 0 {
			break
		}
		batchEndID := batch[len(batch)-1].id

		type encodedCand struct {
			id      int64
			oldText string
			blob    []byte
		}
		toWrite := make([]encodedCand, 0, len(batch))
		batchOrigBytes := int64(0)
		batchCompBytes := int64(0)
		batchSkipped := 0
		for _, r := range batch {
			if r.codec != SnippetCodecPlain {
				continue
			}
			if len(r.text) < opts.MinBytes {
				batchSkipped++
				continue
			}
			codec, _, blob, encErr := encodeSnippetZstd(r.text, level, opts.MinChars, opts.MinBytes, opts.MinSavingsBytes)
			if encErr != nil {
				return rep, encErr
			}
			if codec == SnippetCodecPlain {
				batchSkipped++
				continue
			}
			batchOrigBytes += int64(len(r.text))
			batchCompBytes += int64(len(blob))
			toWrite = append(toWrite, encodedCand{id: r.id, oldText: r.text, blob: blob})
		}

		if opts.DryRun {
			lastID = batchEndID
			rep.RowsScanned += len(batch)
			rep.RowsSkipped += batchSkipped
			rep.RowsCompressed += len(toWrite)
			rep.OriginalBytes += batchOrigBytes
			rep.CompressedBytes += batchCompBytes
		} else if len(toWrite) > 0 {
			runCompactBatchTestHook()
			if !setRemainingBusyTimeout() {
				if rep.Batches > 0 {
					lastID = prevLastID
					stoppedByBudgetOrCap = true
					break
				}
				// Commit the already-encoded first batch with a tiny lock cap so
				// slow CPUs or instrumented CI runs still make forward progress
				// instead of discarding the same batch on every invocation.
				busyGuard.set(ctx, 5*time.Millisecond)
			}
			var batchCompressed, batchCASSkipped int
			tx, txErr := conn.BeginTx(ctx, nil)
			if txErr == nil {
				stmt, pErr := tx.PrepareContext(ctx, `
					UPDATE transcript_events
					SET snippet_codec = ?, text_snippet = '', snippet_blob = ?
					WHERE id = ? AND snippet_codec = 0 AND COALESCE(text_snippet, '') = ?
				`)
				if pErr != nil {
					_ = tx.Rollback()
					txErr = pErr
				} else {
					for _, item := range toWrite {
						res, eErr := stmt.ExecContext(ctx, SnippetCodecZstd, item.blob, item.id, item.oldText)
						if eErr != nil {
							txErr = eErr
							break
						}
						aff, aErr := res.RowsAffected()
						if aErr != nil {
							txErr = aErr
							break
						}
						if aff == 1 {
							batchCompressed++
						} else {
							batchCASSkipped++
						}
					}
					_ = stmt.Close()
					if txErr == nil && opts.Resume {
						txErr = writeCompactCursor(ctx, tx, batchEndID)
					}
					if txErr != nil {
						_ = tx.Rollback()
					} else {
						txErr = tx.Commit()
					}
				}
			}
			if txErr != nil {
				if opts.Budget > 0 && ctx.Err() == nil && isSQLiteBusyErr(txErr) {
					// Preserve prevLastID so the next call retries this exact batch.
					lastID = prevLastID
					stoppedByBudgetOrCap = true
					rep.LockBusyStopped = true
					break
				}
				return rep, fmt.Errorf("commit compact batch: %w", txErr)
			}
			lastID = batchEndID
			if opts.Resume {
				persistedCursor = batchEndID
			}
			rep.RowsScanned += len(batch)
			rep.RowsSkipped += batchSkipped
			rep.RowsCompressed += batchCompressed
			rep.RowsCASSkipped += batchCASSkipped
			rep.OriginalBytes += batchOrigBytes
			rep.CompressedBytes += batchCompBytes
			rep.Batches++
		} else {
			// Empty/already-compressed/skipped PK page: advance cursor in memory without
			// paying a per-page SQLite commit; persisted once on early stop (budget/cap)
			// or reset to 0 when the sweep reaches hotCutoffID.
			lastID = batchEndID
			rep.RowsScanned += len(batch)
			rep.RowsSkipped += batchSkipped
		}

		if len(batch) < limit {
			break
		}
	}

	if stoppedByBudgetOrCap && hasColdRegion {
		if rep.LockBusyStopped {
			// A candidate batch was fetched and could not commit due to write lock contention.
			rep.HasMore = true
			rep.NextAfterID = lastID
		} else {
			// O(log N) primary-key-only probe (no non-indexed column filters, never rescans).
			var more int
			err := conn.QueryRowContext(ctx, `
				SELECT 1 FROM transcript_events
				WHERE id > ? AND id < ?
				ORDER BY id ASC
				LIMIT 1
			`, lastID, hotCutoffID).Scan(&more)
			if err == nil && more == 1 {
				rep.HasMore = true
				rep.NextAfterID = lastID
			}
		}
	}

	// If we stopped early after advancing past one or more empty/skipped PK pages,
	// persist the advanced cursor once so the next invocation never rescans them.
	if rep.HasMore && !opts.DryRun && opts.Resume && lastID > persistedCursor {
		if opts.Budget > 0 {
			rem := opts.Budget - time.Since(start)
			if rem < 5*time.Millisecond {
				rem = 5 * time.Millisecond
			}
			busyGuard.set(ctx, rem)
		}
		if curErr := writeCompactCursor(ctx, conn, lastID); curErr != nil {
			if opts.Budget > 0 && ctx.Err() == nil && isSQLiteBusyErr(curErr) {
				rep.LockBusyStopped = true
				rep.NextAfterID = persistedCursor
			} else {
				return rep, fmt.Errorf("advance compact cursor: %w", curErr)
			}
		} else {
			persistedCursor = lastID
		}
	}

	if !rep.HasMore {
		rep.NextAfterID = 0
		if err := resetPersistedCursorIfNonZero(); err != nil {
			return rep, err
		}
		if rep.LockBusyStopped && persistedCursor > 0 {
			rep.NextAfterID = persistedCursor
		}
	}

	if !opts.DryRun {
		needVacuum := opts.FullVacuum || (opts.EnableIncrementalVacuum && avMode != 2)
		if needVacuum {
			if opts.EnableIncrementalVacuum && avMode != 2 {
				if _, err := conn.ExecContext(ctx, `PRAGMA auto_vacuum=INCREMENTAL`); err != nil {
					return rep, fmt.Errorf("set auto_vacuum=INCREMENTAL: %w", err)
				}
			}
			_, _ = conn.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`)
			if _, err := conn.ExecContext(ctx, `VACUUM`); err != nil {
				return rep, fmt.Errorf("vacuum after compaction: %w", err)
			}
			_, _ = conn.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`)
			rep.Vacuumed = true
			if newName, newMode, mErr := readAutoVacuumMode(ctx, conn); mErr == nil {
				avMode = newMode
				rep.AutoVacuumMode = newName
			}
		} else if opts.IncrementalVacuum && avMode == 2 {
			// Under a finite Budget, NEVER run unbounded incremental_vacuum or a blocking
			// TRUNCATE checkpoint, skip vacuum on small databases (<= HotWindowEvents),
			// and only trigger budgeted incremental_vacuum once >= 256 freelist pages (1 MiB)
			// have accumulated so tiny foreground passes do not pay a checkpoint every call.
			allowIncVac := hasColdRegion || opts.Budget <= 0
			var freeNow int64
			if allowIncVac {
				_ = conn.QueryRowContext(ctx, `PRAGMA freelist_count`).Scan(&freeNow)
			}
			minFree := int64(1)
			if opts.Budget > 0 {
				minFree = budgetedIncVacuumMinFreelist
			}
			if allowIncVac && freeNow >= minFree && !rep.LockBusyStopped && ctx.Err() == nil && setRemainingBusyTimeout() {
				pages := opts.IncrementalVacuumPages
				if opts.Budget > 0 && pages <= 0 {
					pages = 256
				}
				pragma := `PRAGMA incremental_vacuum`
				if pages > 0 {
					pragma = fmt.Sprintf(`PRAGMA incremental_vacuum(%d)`, pages)
				}
				if _, vErr := conn.ExecContext(ctx, pragma); vErr != nil {
					if opts.Budget > 0 && ctx.Err() == nil && isSQLiteBusyErr(vErr) {
						rep.LockBusyStopped = true
					} else {
						return rep, fmt.Errorf("incremental_vacuum: %w", vErr)
					}
				} else {
					if opts.Budget > 0 {
						_, _ = conn.ExecContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`)
					} else {
						_, _ = conn.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`)
					}
					rep.IncrementalVacuumed = true
				}
			}
		}
	}

	_ = conn.QueryRowContext(ctx, `PRAGMA freelist_count`).Scan(&rep.FreelistPagesAfter)
	rep.DBBytesAfter = fileSizeOrZero(s.dbPath)
	rep.WALBytesAfter = fileSizeOrZero(s.dbPath + "-wal")
	rep.DurationMs = time.Since(start).Milliseconds()
	return rep, nil
}

// FTSRebuildReport summarizes a Go-driven transcript_fts rebuild.
type FTSRebuildReport struct {
	RowsIndexed int   `json:"rowsIndexed"`
	DurationMs  int64 `json:"durationMs"`
}

type sqlTxPreparer interface {
	sqlExecQueryer
	PrepareContext(ctx context.Context, query string) (*sql.Stmt, error)
}

// populateTranscriptFTSTx streams every row of transcript_events in bounded pages
// (cursorless first page so explicit id <= 0 rows are included) and inserts them into
// transcript_fts. When normalized is true, compressed snippets are decoded in Go.
func populateTranscriptFTSTx(ctx context.Context, tx sqlTxPreparer, normalized bool, pageSize int) (int64, error) {
	if pageSize <= 0 {
		pageSize = 1000
	}
	insStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched)
		VALUES (?, ?, ?, ?)
	`)
	if err != nil {
		return 0, err
	}
	defer insStmt.Close()

	type rowData struct {
		id    int64
		text  string
		tool  string
		files string
	}
	var lastID int64
	hasLastID := false
	indexed := int64(0)
	for {
		if err := ctx.Err(); err != nil {
			return indexed, err
		}
		var (
			rows *sql.Rows
			qErr error
		)
		if normalized {
			if !hasLastID {
				rows, qErr = tx.QueryContext(ctx, `
					SELECT id, snippet_codec, COALESCE(text_snippet, ''), snippet_blob,
					       COALESCE(tool_name, ''), COALESCE(files_touched, '')
					FROM transcript_events ORDER BY id ASC LIMIT ?
				`, pageSize)
			} else {
				rows, qErr = tx.QueryContext(ctx, `
					SELECT id, snippet_codec, COALESCE(text_snippet, ''), snippet_blob,
					       COALESCE(tool_name, ''), COALESCE(files_touched, '')
					FROM transcript_events WHERE id > ? ORDER BY id ASC LIMIT ?
				`, lastID, pageSize)
			}
		} else {
			if !hasLastID {
				rows, qErr = tx.QueryContext(ctx, `
					SELECT id, COALESCE(text_snippet, ''), COALESCE(tool_name, ''), COALESCE(files_touched, '')
					FROM transcript_events ORDER BY id ASC LIMIT ?
				`, pageSize)
			} else {
				rows, qErr = tx.QueryContext(ctx, `
					SELECT id, COALESCE(text_snippet, ''), COALESCE(tool_name, ''), COALESCE(files_touched, '')
					FROM transcript_events WHERE id > ? ORDER BY id ASC LIMIT ?
				`, lastID, pageSize)
			}
		}
		if qErr != nil {
			return indexed, qErr
		}
		page := make([]rowData, 0, pageSize)
		for rows.Next() {
			var it rowData
			if normalized {
				var codec int
				var plain string
				var blob []byte
				if scanErr := rows.Scan(&it.id, &codec, &plain, &blob, &it.tool, &it.files); scanErr != nil {
					_ = rows.Close()
					return indexed, scanErr
				}
				decoded, decErr := decodeSnippet(codec, plain, blob)
				if decErr != nil {
					_ = rows.Close()
					return indexed, fmt.Errorf("decode event %d for FTS: %w", it.id, decErr)
				}
				it.text = decoded
			} else {
				if scanErr := rows.Scan(&it.id, &it.text, &it.tool, &it.files); scanErr != nil {
					_ = rows.Close()
					return indexed, scanErr
				}
			}
			page = append(page, it)
		}
		if rErr := rows.Err(); rErr != nil {
			_ = rows.Close()
			return indexed, rErr
		}
		_ = rows.Close()
		if len(page) == 0 {
			break
		}
		lastID = page[len(page)-1].id
		hasLastID = true
		for _, item := range page {
			if _, err := insStmt.ExecContext(ctx, item.id, item.text, item.tool, item.files); err != nil {
				return indexed, fmt.Errorf("insert fts rowid %d: %w", item.id, err)
			}
			indexed++
		}
		if len(page) < pageSize {
			break
		}
	}
	return indexed, nil
}

// RebuildTranscriptFTS atomically drops and recreates transcript_fts (contentless_delete=1)
// by decoding every row in transcript_events in Go, then verifies FTS5 structural integrity.
func (s *Store) RebuildTranscriptFTS(ctx context.Context) (*FTSRebuildReport, error) {
	if !s.normalizedTranscripts {
		return nil, errors.New("Go-driven FTS rebuild requires schema v9+")
	}
	start := time.Now()
	var count int64
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if _, err := tx.ExecContext(ctx, `DROP TABLE IF EXISTS transcript_fts`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			CREATE VIRTUAL TABLE transcript_fts USING fts5(
				text_snippet, tool_name, files_touched,
				content='', contentless_delete=1
			)
		`); err != nil {
			return err
		}
		var popErr error
		count, popErr = populateTranscriptFTSTx(ctx, tx, true, 1000)
		if popErr != nil {
			return popErr
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO transcript_fts(transcript_fts) VALUES('integrity-check')`); err != nil {
			return fmt.Errorf("post-rebuild FTS integrity-check: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &FTSRebuildReport{
		RowsIndexed: int(count),
		DurationMs:  time.Since(start).Milliseconds(),
	}, nil
}

// FTSVerifyOpts configures Go-driven verification of contentless_delete FTS5 consistency.
type FTSVerifyOpts struct {
	// SampleLimit caps how many rows undergo content/token verification (0 = verify every row).
	SampleLimit int
	// MaxReportedIDs caps example failing row IDs returned per category (default 20).
	MaxReportedIDs int
}

// FTSVerifyReport reports structural and content-level FTS5 consistency against transcript_events.
type FTSVerifyReport struct {
	OK                bool    `json:"ok"`
	StructuralChecked bool    `json:"structuralChecked"`
	StructuralOK      bool    `json:"structuralOk"`
	TotalEvents       int     `json:"totalEvents"`
	TotalFTSDocs      int     `json:"totalFtsDocs"`
	CheckedRows       int     `json:"checkedRows"`
	MissingRows       int     `json:"missingRows"`
	OrphanRows        int     `json:"orphanRows"`
	MismatchedRows    int     `json:"mismatchedRows"`
	MissingRowIDs     []int64 `json:"missingRowIds,omitempty"`
	OrphanRowIDs      []int64 `json:"orphanRowIds,omitempty"`
	MismatchedRowIDs  []int64 `json:"mismatchedRowIds,omitempty"`
	DurationMs        int64   `json:"durationMs"`
}

// VerifyTranscriptFTSConsistency verifies that transcript_fts (contentless_delete=1) matches
// the authoritative decoded rows of transcript_events within a single read-only SQLite snapshot:
//   1. FTS5 internal structural integrity-check,
//   2. Missing rows (present in transcript_events, absent from transcript_fts_docsize),
//   3. Orphan/residual rows (present in transcript_fts_docsize, absent from transcript_events),
//   4. Exact per-column docsize AND complete ordered token sequence (term, doc, col, offset)
//      streamed in bounded pages so full verification never loads the whole DB into memory.
func (s *Store) VerifyTranscriptFTSConsistency(ctx context.Context, opts FTSVerifyOpts) (*FTSVerifyReport, error) {
	if !s.normalizedTranscripts {
		return nil, errors.New("Go-driven FTS verification requires schema v9+")
	}
	if opts.MaxReportedIDs <= 0 {
		opts.MaxReportedIDs = 20
	}
	start := time.Now()
	rep := &FTSVerifyReport{}

	// 1. Structural FTS5 check (runs outside the streaming snapshot transaction so no write
	// lock is held during full-table verification; skipped explicitly on query_only connections).
	var queryOnly int
	_ = s.sqldb.QueryRowContext(ctx, `PRAGMA query_only`).Scan(&queryOnly)
	if queryOnly == 0 {
		if _, err := s.sqldb.ExecContext(ctx, `INSERT INTO transcript_fts(transcript_fts) VALUES('integrity-check')`); err != nil {
			rep.StructuralChecked = true
			return rep, fmt.Errorf("fts5 structural integrity-check failed: %w", err)
		}
		rep.StructuralChecked = true
		rep.StructuralOK = true
	}

	// Hold ONE read-only SQLite snapshot across rowid-set and streaming content checks.
	tx, err := s.sqldb.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return rep, err
	}
	defer func() { _ = tx.Rollback() }()

	// 2. Count + missing/orphan rowid sets via transcript_fts_docsize.
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events`).Scan(&rep.TotalEvents); err != nil {
		return rep, err
	}
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_fts_docsize`).Scan(&rep.TotalFTSDocs); err != nil {
		return rep, err
	}

	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM transcript_events te
		LEFT JOIN transcript_fts_docsize d ON d.id = te.id
		WHERE d.id IS NULL
	`).Scan(&rep.MissingRows); err != nil {
		return rep, err
	}
	if rep.MissingRows > 0 {
		ids, err := collectEventIDs(ctx, tx, `
			SELECT te.id FROM transcript_events te
			LEFT JOIN transcript_fts_docsize d ON d.id = te.id
			WHERE d.id IS NULL
			ORDER BY te.id ASC LIMIT ?
		`, opts.MaxReportedIDs)
		if err != nil {
			return rep, err
		}
		rep.MissingRowIDs = ids
	}

	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM transcript_fts_docsize d
		LEFT JOIN transcript_events te ON te.id = d.id
		WHERE te.id IS NULL
	`).Scan(&rep.OrphanRows); err != nil {
		return rep, err
	}
	if rep.OrphanRows > 0 {
		ids, err := collectEventIDs(ctx, tx, `
			SELECT d.id FROM transcript_fts_docsize d
			LEFT JOIN transcript_events te ON te.id = d.id
			WHERE te.id IS NULL
			ORDER BY d.id ASC LIMIT ?
		`, opts.MaxReportedIDs)
		if err != nil {
			return rep, err
		}
		rep.OrphanRowIDs = ids
	}

	// 3. Stream rows in bounded pages inside the same snapshot and verify exact
	// per-column docsize + exact ordered token sequence (term, col, offset) using
	// an ephemeral in-memory FTS5 unicode61 reference oracle.
	// Because docsize proves the exact token count N_col in each column, matching
	// the complete exact phrase "t_0 t_1 ... t_{N_col-1}" on (rowid, col) proves
	// every single (term, doc, col, offset) is identical (no tail swaps, no inversions,
	// no frequency drift).
	refDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return rep, fmt.Errorf("open fts verify oracle: %w", err)
	}
	defer refDB.Close()
	refDB.SetMaxOpenConns(1)
	if _, err := refDB.ExecContext(ctx, `
		CREATE VIRTUAL TABLE ref_fts USING fts5(text_snippet, tool_name, files_touched);
		CREATE VIRTUAL TABLE ref_vocab USING fts5vocab(ref_fts, instance);
	`); err != nil {
		return rep, fmt.Errorf("init fts verify oracle: %w", err)
	}

	type checkRow struct {
		id      int64
		codec   int
		plain   string
		blob    []byte
		tool    string
		files   string
		docsize []byte
	}

	const pageSize = 500
	var lastID int64
	hasLastID := false
	joinRows := rep.TotalEvents - rep.MissingRows
	if joinRows < 0 {
		joinRows = 0
	}
	sampleTarget := 0
	if opts.SampleLimit > 0 && joinRows > opts.SampleLimit {
		sampleTarget = opts.SampleLimit
	}
	seenIdx := 0

	shouldVerifySampleIndex := func(idx int) bool {
		if sampleTarget <= 0 {
			return true
		}
		if idx == 0 {
			return true
		}
		if sampleTarget == 1 {
			return false
		}
		if idx == joinRows-1 {
			return true
		}
		// Uniform integer Bresenham distribution across [0, joinRows-1] guaranteeing
		// exact SampleLimit rows spanning both head and tail even when joinRows < 2*SampleLimit.
		curBucket := (int64(idx) * int64(sampleTarget-1)) / int64(joinRows-1)
		prevBucket := (int64(idx-1) * int64(sampleTarget-1)) / int64(joinRows-1)
		return curBucket > prevBucket
	}

	for {
		if err := ctx.Err(); err != nil {
			return rep, err
		}
		if sampleTarget > 0 && rep.CheckedRows >= sampleTarget {
			break
		}
		var rows *sql.Rows
		if !hasLastID {
			rows, err = tx.QueryContext(ctx, `
				SELECT te.id, te.snippet_codec, COALESCE(te.text_snippet, ''), te.snippet_blob,
				       COALESCE(te.tool_name, ''), COALESCE(te.files_touched, ''), d.sz
				FROM transcript_events te
				JOIN transcript_fts_docsize d ON d.id = te.id
				ORDER BY te.id ASC
				LIMIT ?
			`, pageSize)
		} else {
			rows, err = tx.QueryContext(ctx, `
				SELECT te.id, te.snippet_codec, COALESCE(te.text_snippet, ''), te.snippet_blob,
				       COALESCE(te.tool_name, ''), COALESCE(te.files_touched, ''), d.sz
				FROM transcript_events te
				JOIN transcript_fts_docsize d ON d.id = te.id
				WHERE te.id > ?
				ORDER BY te.id ASC
				LIMIT ?
			`, lastID, pageSize)
		}
		if err != nil {
			return rep, err
		}
		page := make([]checkRow, 0, pageSize)
		for rows.Next() {
			var r checkRow
			if scanErr := rows.Scan(&r.id, &r.codec, &r.plain, &r.blob, &r.tool, &r.files, &r.docsize); scanErr != nil {
				_ = rows.Close()
				return rep, scanErr
			}
			page = append(page, r)
		}
		if rErr := rows.Err(); rErr != nil {
			_ = rows.Close()
			return rep, rErr
		}
		_ = rows.Close()
		if len(page) == 0 {
			break
		}
		lastID = page[len(page)-1].id
		hasLastID = true

		for _, r := range page {
			if err := ctx.Err(); err != nil {
				return rep, err
			}
			if sampleTarget > 0 {
				if rep.CheckedRows >= sampleTarget {
					break
				}
				if !shouldVerifySampleIndex(seenIdx) {
					seenIdx++
					continue
				}
			}
			seenIdx++
			rep.CheckedRows++

			decoded, decErr := decodeSnippet(r.codec, r.plain, r.blob)
			if decErr != nil {
				rep.MismatchedRows++
				if len(rep.MismatchedRowIDs) < opts.MaxReportedIDs {
					rep.MismatchedRowIDs = append(rep.MismatchedRowIDs, r.id)
				}
				continue
			}

			if _, err := refDB.ExecContext(ctx, `DELETE FROM ref_fts`); err != nil {
				return rep, err
			}
			if _, err := refDB.ExecContext(ctx, `INSERT INTO ref_fts(rowid, text_snippet, tool_name, files_touched) VALUES (1, ?, ?, ?)`, decoded, r.tool, r.files); err != nil {
				return rep, err
			}
			var expectedSz []byte
			if err := refDB.QueryRowContext(ctx, `SELECT sz FROM ref_fts_docsize WHERE id = 1`).Scan(&expectedSz); err != nil {
				return rep, err
			}
			if !bytes.Equal(expectedSz, r.docsize) {
				rep.MismatchedRows++
				if len(rep.MismatchedRowIDs) < opts.MaxReportedIDs {
					rep.MismatchedRowIDs = append(rep.MismatchedRowIDs, r.id)
				}
				continue
			}

			// Collect complete ordered token list per column from the reference oracle.
			tokRows, err := refDB.QueryContext(ctx, `SELECT col, term FROM ref_vocab ORDER BY col, offset ASC`)
			if err != nil {
				return rep, err
			}
			colTokens := map[string][]string{}
			for tokRows.Next() {
				var col, term string
				if scanErr := tokRows.Scan(&col, &term); scanErr != nil {
					_ = tokRows.Close()
					return rep, scanErr
				}
				colTokens[col] = append(colTokens[col], term)
			}
			if trErr := tokRows.Err(); trErr != nil {
				_ = tokRows.Close()
				return rep, trErr
			}
			_ = tokRows.Close()

			rowMismatch := false
			for col, toks := range colTokens {
				if len(toks) == 0 {
					continue
				}
				var pb strings.Builder
				pb.WriteString(col)
				pb.WriteString(` : "`)
				for i, tok := range toks {
					if i > 0 {
						pb.WriteByte(' ')
					}
					pb.WriteString(strings.ReplaceAll(tok, `"`, `""`))
				}
				pb.WriteByte('"')
				var matched int
				err := tx.QueryRowContext(
					ctx,
					`SELECT 1 FROM transcript_fts WHERE rowid = ? AND transcript_fts MATCH ?`,
					r.id, pb.String(),
				).Scan(&matched)
				if err != nil {
					rowMismatch = true
					break
				}
			}
			if rowMismatch {
				rep.MismatchedRows++
				if len(rep.MismatchedRowIDs) < opts.MaxReportedIDs {
					rep.MismatchedRowIDs = append(rep.MismatchedRowIDs, r.id)
				}
			}
		}

		if len(page) < pageSize {
			break
		}
	}

	rep.OK = (!rep.StructuralChecked || rep.StructuralOK) && rep.MissingRows == 0 && rep.OrphanRows == 0 && rep.MismatchedRows == 0
	rep.DurationMs = time.Since(start).Milliseconds()
	return rep, nil
}
