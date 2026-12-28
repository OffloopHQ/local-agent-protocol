package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"time"

	"github.com/pressly/goose/v3"

	"github.com/OffloopHQ/local-agent-protocol/spec"
)

const (
	transcriptCompressionMigrationVersion int64 = 9
	transcriptCompressionMoveBatchSize          = 2000
	transcriptCompressionFTSBatchSize           = 2000
)

var (
	// ErrInsufficientDiskSpace is returned before schema v9 migration when the target
	// filesystem does not have enough free space for WAL and page reuse overhead.
	ErrInsufficientDiskSpace = errors.New("insufficient free disk space for schema v9 migration")

	errDiskSpaceUnsupported = errors.New("disk space check unsupported on this platform")

	// Test hooks (nil / default in production).
	availableDiskBytesFn                    = availableDiskBytes
	transcriptCompressionAfterBatchHook     func(movedRows int) error
	transcriptCompressionDownAfterBatchHook func(movedRows int) error
)

// newGooseProvider constructs the canonical Goose v3 provider combining the
// embedded SQL migrations (0001..0008) with the transactional Go migration 0009.
func newGooseProvider(sqldb *sql.DB) (*goose.Provider, error) {
	migFS, err := fs.Sub(spec.MigrationsFS, "v0.1/migrations")
	if err != nil {
		return nil, fmt.Errorf("load embedded migrations: %w", err)
	}
	transcriptCompressionMig := goose.NewGoMigration(
		transcriptCompressionMigrationVersion,
		&goose.GoFunc{RunTx: migrateTranscriptCompressionUpTx},
		&goose.GoFunc{RunTx: migrateTranscriptCompressionDownTx},
	)
	provider, err := goose.NewProvider(
		goose.DialectSQLite3,
		sqldb,
		migFS,
		goose.WithGoMigrations(transcriptCompressionMig),
	)
	if err != nil {
		return nil, fmt.Errorf("init goose provider: %w", err)
	}
	return provider, nil
}

// requiredTranscriptCompressionFreeBytes estimates the minimum free filesystem bytes needed
// before running the single-transaction batched transcript compression migration on an
// existing database. Includes full WAL footprint plus a bounded safety margin (16 MiB..128 MiB).
func requiredTranscriptCompressionFreeBytes(dbBytes int64) int64 {
	if dbBytes <= 0 {
		return 0
	}
	margin := dbBytes / 4
	if margin < 16<<20 {
		margin = 16 << 20
	}
	if margin > 128<<20 {
		margin = 128 << 20
	}
	return dbBytes + margin
}

func preflightTranscriptCompressionDiskSpace(ctx context.Context, sqldb *sql.DB, dbPath string, targetVersion int64) error {
	if dbPath == "" || isInMemoryDBPath(dbPath) {
		return nil
	}
	if targetVersion > 0 && targetVersion < transcriptCompressionMigrationVersion {
		return nil
	}

	// Only enforce when upgrading an existing pre-compression database that already has schema tables.
	var hasGoose int
	if err := sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'goose_db_version'`).Scan(&hasGoose); err != nil {
		return err
	}
	if hasGoose == 0 {
		return nil
	}
	var curVer int64
	if err := sqldb.QueryRowContext(ctx, `SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`).Scan(&curVer); err != nil {
		return err
	}
	if curVer == 0 || curVer >= transcriptCompressionMigrationVersion {
		return nil
	}

	dbBytes := fileSizeOrZero(dbPath) + fileSizeOrZero(dbPath+"-wal")
	required := requiredTranscriptCompressionFreeBytes(dbBytes)
	if required <= 0 {
		return nil
	}
	avail, err := availableDiskBytesFn(filepath.Dir(dbPath))
	if errors.Is(err, errDiskSpaceUnsupported) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check available disk space before v9 migration: %w", err)
	}
	if avail < uint64(required) {
		return fmt.Errorf("%w: need at least %d bytes free for %s (db+wal=%d bytes), only %d bytes available",
			ErrInsufficientDiskSpace, required, dbPath, dbBytes, avail)
	}
	return nil
}

func readTranscriptHighWaterTx(ctx context.Context, tx *sql.Tx) (int64, error) {
	var maxID int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(id), 0) FROM transcript_events`).Scan(&maxID); err != nil {
		return 0, err
	}
	var hasSeqTable int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_sequence'`).Scan(&hasSeqTable); err != nil {
		return 0, err
	}
	var seqVal int64
	if hasSeqTable > 0 {
		err := tx.QueryRowContext(ctx, `SELECT seq FROM sqlite_sequence WHERE name = 'transcript_events'`).Scan(&seqVal)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return 0, err
		}
	}
	if seqVal > maxID {
		return seqVal, nil
	}
	return maxID, nil
}

func restoreTranscriptHighWaterTx(ctx context.Context, tx *sql.Tx, highWater int64) error {
	if highWater <= 0 {
		return nil
	}
	res, err := tx.ExecContext(ctx, `UPDATE sqlite_sequence SET seq = MAX(seq, ?) WHERE name = 'transcript_events'`, highWater)
	if err != nil {
		return err
	}
	aff, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if aff == 0 {
		if _, err := tx.ExecContext(ctx, `INSERT INTO sqlite_sequence (name, seq) VALUES ('transcript_events', ?)`, highWater); err != nil {
			return err
		}
	}
	return nil
}

// migrateTranscriptCompressionUpTx upgrades transcript_events + transcript_fts in ONE atomic transaction:
//  1. Record autoincrement high-water mark (preserving deleted-tail / empty-table seq).
//  2. Create ref/meta tables and backfill distinct session URIs and raw paths.
//  3. Compute the recent-5,000 plaintext hot-window cutoff.
//  4. Drop legacy triggers, legacy FTS5, and legacy session index to free pages early.
//  5. Move rows in 2,000-row batches: read batch -> close cursor -> delete batch from
//     legacy table (returning pages to SQLite's in-tx freelist) -> Zstd-compress cold
//     rows directly -> insert into transcript_events_normalized_tmp (reusing freed pages).
//  6. Drop empty legacy table, rename staging table, restore sqlite_sequence high-water mark,
//     and create the normalized (session_ref_id, seq) index.
//  7. Build contentless_delete=1 FTS5 last by streaming and decoding rows, then verify.
func migrateTranscriptCompressionUpTx(ctx context.Context, tx *sql.Tx) error {
	highWaterID, err := readTranscriptHighWaterTx(ctx, tx)
	if err != nil {
		return fmt.Errorf("v9 read high-water id: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS transcript_session_refs (
			id          INTEGER PRIMARY KEY AUTOINCREMENT,
			session_uri TEXT NOT NULL UNIQUE
		);
		CREATE TABLE IF NOT EXISTS transcript_path_refs (
			id       INTEGER PRIMARY KEY AUTOINCREMENT,
			raw_file TEXT NOT NULL UNIQUE
		);
		CREATE TABLE IF NOT EXISTS transcript_storage_meta (
			key   TEXT PRIMARY KEY,
			value TEXT NOT NULL
		);
	`); err != nil {
		return fmt.Errorf("v9 create ref tables: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO transcript_session_refs (session_uri)
		SELECT DISTINCT session_uri FROM transcript_events ORDER BY session_uri;
		INSERT OR IGNORE INTO transcript_path_refs (raw_file)
		SELECT DISTINCT raw_file FROM transcript_events ORDER BY raw_file;
	`); err != nil {
		return fmt.Errorf("v9 backfill ref tables: %w", err)
	}

	sessRefMap := map[string]int64{}
	sRows, err := tx.QueryContext(ctx, `SELECT id, session_uri FROM transcript_session_refs`)
	if err != nil {
		return fmt.Errorf("v9 load session refs: %w", err)
	}
	for sRows.Next() {
		var id int64
		var uri string
		if scanErr := sRows.Scan(&id, &uri); scanErr != nil {
			_ = sRows.Close()
			return scanErr
		}
		sessRefMap[uri] = id
	}
	if rErr := sRows.Err(); rErr != nil {
		_ = sRows.Close()
		return rErr
	}
	_ = sRows.Close()

	pathRefMap := map[string]int64{}
	pRows, err := tx.QueryContext(ctx, `SELECT id, raw_file FROM transcript_path_refs`)
	if err != nil {
		return fmt.Errorf("v9 load path refs: %w", err)
	}
	for pRows.Next() {
		var id int64
		var rf string
		if scanErr := pRows.Scan(&id, &rf); scanErr != nil {
			_ = pRows.Close()
			return scanErr
		}
		pathRefMap[rf] = id
	}
	if rErr := pRows.Err(); rErr != nil {
		_ = pRows.Close()
		return rErr
	}
	_ = pRows.Close()

	// Determine the hot-window cutoff before deleting any legacy rows.
	var hotCutoffID int64
	hasHotCutoff := true
	err = tx.QueryRowContext(
		ctx,
		`SELECT id FROM transcript_events ORDER BY id DESC LIMIT 1 OFFSET ?`,
		defaultCompactHotWindowEvents-1,
	).Scan(&hotCutoffID)
	if errors.Is(err, sql.ErrNoRows) {
		hasHotCutoff = false
	} else if err != nil {
		return fmt.Errorf("v9 compute hot cutoff: %w", err)
	}

	// Free legacy FTS5, triggers, and session index pages before moving rows so
	// SQLite can reuse those pages immediately inside this transaction.
	if _, err := tx.ExecContext(ctx, `
		DROP TRIGGER IF EXISTS transcript_events_au;
		DROP TRIGGER IF EXISTS transcript_events_ad;
		DROP TRIGGER IF EXISTS transcript_events_ai;
		DROP TABLE IF EXISTS transcript_fts;
		DROP INDEX IF EXISTS idx_transcript_events_session;
	`); err != nil {
		return fmt.Errorf("v9 drop legacy fts and triggers: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
		CREATE TABLE transcript_events_normalized_tmp (
			id              INTEGER PRIMARY KEY AUTOINCREMENT,
			session_ref_id  INTEGER NOT NULL REFERENCES transcript_session_refs(id),
			turn_id         TEXT,
			seq             INTEGER NOT NULL,
			role            TEXT NOT NULL,
			kind            TEXT NOT NULL,
			tool_name       TEXT,
			files_touched   TEXT,
			snippet_codec   INTEGER NOT NULL DEFAULT 0,
			text_snippet    TEXT,
			snippet_blob    BLOB,
			raw_file_ref_id INTEGER NOT NULL REFERENCES transcript_path_refs(id),
			raw_offset      INTEGER NOT NULL,
			raw_len         INTEGER NOT NULL,
			created_at      INTEGER NOT NULL
		);
	`); err != nil {
		return fmt.Errorf("create transcript_events_normalized_tmp: %w", err)
	}

	insStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO transcript_events_normalized_tmp (
			id, session_ref_id, turn_id, seq, role, kind, tool_name, files_touched,
			snippet_codec, text_snippet, snippet_blob,
			raw_file_ref_id, raw_offset, raw_len, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		return fmt.Errorf("v9 prepare insert: %w", err)
	}
	defer insStmt.Close()

	type legacyRow struct {
		id           int64
		sessionURI   string
		turnID       sql.NullString
		seq          int
		role         string
		kind         string
		toolName     sql.NullString
		filesTouched sql.NullString
		textSnippet  sql.NullString
		rawFile      string
		rawOffset    int64
		rawLen       int64
		createdAt    int64
	}

	movedTotal := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, `
			SELECT id, session_uri, turn_id, seq, role, kind, tool_name, files_touched,
			       text_snippet, raw_file, raw_offset, raw_len, created_at
			FROM transcript_events
			ORDER BY id ASC
			LIMIT ?
		`, transcriptCompressionMoveBatchSize)
		if err != nil {
			return fmt.Errorf("read legacy transcript batch: %w", err)
		}
		batch := make([]legacyRow, 0, transcriptCompressionMoveBatchSize)
		for rows.Next() {
			var r legacyRow
			if scanErr := rows.Scan(
				&r.id, &r.sessionURI, &r.turnID, &r.seq, &r.role, &r.kind,
				&r.toolName, &r.filesTouched, &r.textSnippet,
				&r.rawFile, &r.rawOffset, &r.rawLen, &r.createdAt,
			); scanErr != nil {
				_ = rows.Close()
				return scanErr
			}
			batch = append(batch, r)
		}
		if rErr := rows.Err(); rErr != nil {
			_ = rows.Close()
			return rErr
		}
		_ = rows.Close()

		if len(batch) == 0 {
			break
		}

		// Delete this batch from the legacy table BEFORE inserting into v9 so SQLite
		// immediately recycles the freed pages inside the same transaction.
		maxBatchID := batch[len(batch)-1].id
		if _, err := tx.ExecContext(ctx, `DELETE FROM transcript_events WHERE id <= ?`, maxBatchID); err != nil {
			return fmt.Errorf("v9 delete legacy batch <= %d: %w", maxBatchID, err)
		}

		for _, r := range batch {
			sid, ok := sessRefMap[r.sessionURI]
			if !ok {
				return fmt.Errorf("v9 missing session_ref_id for %q", r.sessionURI)
			}
			pid, ok := pathRefMap[r.rawFile]
			if !ok {
				return fmt.Errorf("v9 missing raw_file_ref_id for %q", r.rawFile)
			}

			codec := SnippetCodecPlain
			var textCol any = r.textSnippet
			var blobCol []byte
			if hasHotCutoff && r.id < hotCutoffID && r.textSnippet.Valid {
				var plainOut string
				var encErr error
				codec, plainOut, blobCol, encErr = encodeSnippetZstd(
					r.textSnippet.String, CompressionLevelFast,
					defaultCompactMinChars, defaultCompactMinBytes, defaultCompactMinSavingsBytes,
				)
				if encErr != nil {
					return fmt.Errorf("v9 compress event %d: %w", r.id, encErr)
				}
				if codec != SnippetCodecPlain {
					textCol = ""
				} else {
					textCol = plainOut
				}
			}

			if _, err := insStmt.ExecContext(ctx,
				r.id, sid, r.turnID, r.seq, r.role, r.kind, r.toolName, r.filesTouched,
				codec, textCol, blobCol,
				pid, r.rawOffset, r.rawLen, r.createdAt,
			); err != nil {
				return fmt.Errorf("v9 insert event %d: %w", r.id, err)
			}
			movedTotal++
		}

		if transcriptCompressionAfterBatchHook != nil {
			if err := transcriptCompressionAfterBatchHook(movedTotal); err != nil {
				return err
			}
		}

		if len(batch) < transcriptCompressionMoveBatchSize {
			break
		}
	}
	_ = insStmt.Close()

	if _, err := tx.ExecContext(ctx, `
		DROP TABLE transcript_events;
		ALTER TABLE transcript_events_normalized_tmp RENAME TO transcript_events;
		CREATE INDEX IF NOT EXISTS idx_transcript_events_session
			ON transcript_events(session_ref_id, seq);
	`); err != nil {
		return fmt.Errorf("swap normalized transcript_events table: %w", err)
	}

	if err := restoreTranscriptHighWaterTx(ctx, tx, highWaterID); err != nil {
		return fmt.Errorf("v9 restore sqlite_sequence: %w", err)
	}

	// Build contentless_delete=1 FTS5 last by streaming & decoding v9 rows in bounded pages.
	if _, err := tx.ExecContext(ctx, `
		CREATE VIRTUAL TABLE IF NOT EXISTS transcript_fts USING fts5(
			text_snippet,
			tool_name,
			files_touched,
			content='',
			contentless_delete=1
		);
	`); err != nil {
		return fmt.Errorf("v9 create transcript_fts: %w", err)
	}

	ftsStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched)
		VALUES (?, ?, ?, ?)
	`)
	if err != nil {
		return fmt.Errorf("v9 prepare fts insert: %w", err)
	}
	defer ftsStmt.Close()

	type ftsItem struct {
		id    int64
		text  string
		tool  string
		files string
	}
	var lastID int64
	hasLastID := false
	ftsIndexedCount := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var rows *sql.Rows
		if !hasLastID {
			rows, err = tx.QueryContext(ctx, `
				SELECT id, snippet_codec, COALESCE(text_snippet, ''), snippet_blob,
				       COALESCE(tool_name, ''), COALESCE(files_touched, '')
				FROM transcript_events
				ORDER BY id ASC
				LIMIT ?
			`, transcriptCompressionFTSBatchSize)
		} else {
			rows, err = tx.QueryContext(ctx, `
				SELECT id, snippet_codec, COALESCE(text_snippet, ''), snippet_blob,
				       COALESCE(tool_name, ''), COALESCE(files_touched, '')
				FROM transcript_events
				WHERE id > ?
				ORDER BY id ASC
				LIMIT ?
			`, lastID, transcriptCompressionFTSBatchSize)
		}
		if err != nil {
			return fmt.Errorf("read transcript fts batch: %w", err)
		}
		page := make([]ftsItem, 0, transcriptCompressionFTSBatchSize)
		for rows.Next() {
			var id int64
			var codec int
			var plain, tool, files string
			var blob []byte
			if scanErr := rows.Scan(&id, &codec, &plain, &blob, &tool, &files); scanErr != nil {
				_ = rows.Close()
				return scanErr
			}
			decoded, decErr := decodeSnippet(codec, plain, blob)
			if decErr != nil {
				_ = rows.Close()
				return fmt.Errorf("v9 decode event %d for fts: %w", id, decErr)
			}
			page = append(page, ftsItem{id: id, text: decoded, tool: tool, files: files})
		}
		if rErr := rows.Err(); rErr != nil {
			_ = rows.Close()
			return rErr
		}
		_ = rows.Close()
		if len(page) == 0 {
			break
		}
		lastID = page[len(page)-1].id
		hasLastID = true
		for _, it := range page {
			if _, err := ftsStmt.ExecContext(ctx, it.id, it.text, it.tool, it.files); err != nil {
				return fmt.Errorf("v9 insert fts rowid %d: %w", it.id, err)
			}
			ftsIndexedCount++
		}
		if len(page) < transcriptCompressionFTSBatchSize {
			break
		}
	}
	_ = ftsStmt.Close()

	if ftsIndexedCount != movedTotal {
		return fmt.Errorf("v9 fts row count mismatch: indexed=%d moved=%d", ftsIndexedCount, movedTotal)
	}

	if _, err := tx.ExecContext(ctx, `INSERT INTO transcript_fts(transcript_fts) VALUES('integrity-check')`); err != nil {
		return fmt.Errorf("v9 post-migration fts integrity-check: %w", err)
	}
	return nil
}

// migrateTranscriptCompressionDownTx atomically downgrades the normalized compressed
// transcript schema back to the legacy denormalized schema (v8) inside ONE Goose
// transaction: it validates zero dangling session/path references, drops FTS/index early,
// moves rows in 2,000-row batches (decoding compressed Zstd snippets in memory, closing
// the cursor, deleting the normalized batch to recycle SQLite pages inside the same tx,
// and inserting directly into transcript_events_legacy_tmp), verifies exact row counts
// before dropping normalized tables, restores sqlite_sequence high-water mark, and
// rebuilds + integrity-checks external-content FTS5.
// Any decode error, dangling reference, disk error, or mid-migration crash rolls back
// cleanly leaving the original v9 schema, compressed rows, and compaction cursor intact.
func migrateTranscriptCompressionDownTx(ctx context.Context, tx *sql.Tx) error {
	var totalRows int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events`).Scan(&totalRows); err != nil {
		return fmt.Errorf("down count transcript events: %w", err)
	}
	var danglingSessionRefs int64
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM transcript_events te
		LEFT JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
		WHERE sr.id IS NULL
	`).Scan(&danglingSessionRefs); err != nil {
		return fmt.Errorf("down check dangling session refs: %w", err)
	}
	if danglingSessionRefs > 0 {
		return fmt.Errorf("cannot downgrade transcript compression schema: %d transcript_events rows have missing transcript_session_refs entries", danglingSessionRefs)
	}
	var danglingPathRefs int64
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM transcript_events te
		LEFT JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
		WHERE pr.id IS NULL
	`).Scan(&danglingPathRefs); err != nil {
		return fmt.Errorf("down check dangling path refs: %w", err)
	}
	if danglingPathRefs > 0 {
		return fmt.Errorf("cannot downgrade transcript compression schema: %d transcript_events rows have missing transcript_path_refs entries", danglingPathRefs)
	}

	highWaterID, err := readTranscriptHighWaterTx(ctx, tx)
	if err != nil {
		return fmt.Errorf("down read high-water id: %w", err)
	}

	// Preload compact lookup maps so each 2,000-row move batch avoids repeated JOINs
	// and fails fast if any reference is missing.
	sessRefByID := make(map[int64]string)
	sRows, err := tx.QueryContext(ctx, `SELECT id, session_uri FROM transcript_session_refs`)
	if err != nil {
		return fmt.Errorf("down read transcript_session_refs: %w", err)
	}
	for sRows.Next() {
		var id int64
		var uri string
		if err := sRows.Scan(&id, &uri); err != nil {
			_ = sRows.Close()
			return err
		}
		sessRefByID[id] = uri
	}
	if err := sRows.Err(); err != nil {
		_ = sRows.Close()
		return err
	}
	_ = sRows.Close()

	pathRefByID := make(map[int64]string)
	pRows, err := tx.QueryContext(ctx, `SELECT id, raw_file FROM transcript_path_refs`)
	if err != nil {
		return fmt.Errorf("down read transcript_path_refs: %w", err)
	}
	for pRows.Next() {
		var id int64
		var path string
		if err := pRows.Scan(&id, &path); err != nil {
			_ = pRows.Close()
			return err
		}
		pathRefByID[id] = path
	}
	if err := pRows.Err(); err != nil {
		_ = pRows.Close()
		return err
	}
	_ = pRows.Close()

	// Drop FTS5 and secondary index BEFORE moving rows so SQLite returns their pages
	// to the in-tx freelist immediately for reuse by transcript_events_legacy_tmp.
	if _, err := tx.ExecContext(ctx, `
		DROP TABLE IF EXISTS transcript_fts;
		DROP INDEX IF EXISTS idx_transcript_events_session;
		CREATE TABLE transcript_events_legacy_tmp (
			id            INTEGER PRIMARY KEY AUTOINCREMENT,
			session_uri   TEXT NOT NULL,
			turn_id       TEXT,
			seq           INTEGER NOT NULL,
			role          TEXT NOT NULL,
			kind          TEXT NOT NULL,
			tool_name     TEXT,
			files_touched TEXT,
			text_snippet  TEXT,
			raw_file      TEXT NOT NULL,
			raw_offset    INTEGER NOT NULL,
			raw_len       INTEGER NOT NULL,
			created_at    INTEGER NOT NULL
		);
	`); err != nil {
		return fmt.Errorf("down prepare legacy table: %w", err)
	}

	insStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO transcript_events_legacy_tmp (
			id, session_uri, turn_id, seq, role, kind, tool_name, files_touched,
			text_snippet, raw_file, raw_offset, raw_len, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		return fmt.Errorf("down prepare legacy insert: %w", err)
	}
	defer insStmt.Close()

	type normalizedRow struct {
		id           int64
		sessionRefID int64
		turnID       sql.NullString
		seq          int
		role         string
		kind         string
		toolName     sql.NullString
		filesTouched sql.NullString
		codec        int
		textSnippet  sql.NullString
		snippetBlob  []byte
		rawFileRefID int64
		rawOffset    int64
		rawLen       int64
		createdAt    int64
		decodedText  any
		sessionURI   string
		rawFile      string
	}

	movedTotal := int64(0)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, `
			SELECT id, session_ref_id, turn_id, seq, role, kind, tool_name, files_touched,
			       snippet_codec, text_snippet, snippet_blob, raw_file_ref_id, raw_offset, raw_len, created_at
			FROM transcript_events
			ORDER BY id ASC
			LIMIT ?
		`, transcriptCompressionMoveBatchSize)
		if err != nil {
			return fmt.Errorf("down read normalized batch: %w", err)
		}
		batch := make([]normalizedRow, 0, transcriptCompressionMoveBatchSize)
		for rows.Next() {
			var r normalizedRow
			if scanErr := rows.Scan(
				&r.id, &r.sessionRefID, &r.turnID, &r.seq, &r.role, &r.kind,
				&r.toolName, &r.filesTouched, &r.codec, &r.textSnippet, &r.snippetBlob,
				&r.rawFileRefID, &r.rawOffset, &r.rawLen, &r.createdAt,
			); scanErr != nil {
				_ = rows.Close()
				return scanErr
			}
			batch = append(batch, r)
		}
		if rErr := rows.Err(); rErr != nil {
			_ = rows.Close()
			return rErr
		}
		_ = rows.Close()

		if len(batch) == 0 {
			break
		}

		// Validate references and decode every compressed snippet BEFORE deleting this batch.
		for i := range batch {
			r := &batch[i]
			uri, ok := sessRefByID[r.sessionRefID]
			if !ok {
				return fmt.Errorf("down missing session_ref_id %d for event %d", r.sessionRefID, r.id)
			}
			rawFile, ok := pathRefByID[r.rawFileRefID]
			if !ok {
				return fmt.Errorf("down missing raw_file_ref_id %d for event %d", r.rawFileRefID, r.id)
			}
			r.sessionURI = uri
			r.rawFile = rawFile
			if r.codec == SnippetCodecPlain {
				r.decodedText = r.textSnippet
			} else {
				decoded, decErr := decodeSnippet(r.codec, r.textSnippet.String, r.snippetBlob)
				if decErr != nil {
					return fmt.Errorf("down decode event %d: %w", r.id, decErr)
				}
				r.decodedText = decoded
			}
		}

		// Delete this batch from normalized transcript_events BEFORE inserting into
		// transcript_events_legacy_tmp so SQLite immediately recycles the freed pages.
		maxBatchID := batch[len(batch)-1].id
		if _, err := tx.ExecContext(ctx, `DELETE FROM transcript_events WHERE id <= ?`, maxBatchID); err != nil {
			return fmt.Errorf("down delete normalized batch <= %d: %w", maxBatchID, err)
		}

		for _, r := range batch {
			if _, err := insStmt.ExecContext(ctx,
				r.id, r.sessionURI, r.turnID, r.seq, r.role, r.kind, r.toolName, r.filesTouched,
				r.decodedText, r.rawFile, r.rawOffset, r.rawLen, r.createdAt,
			); err != nil {
				return fmt.Errorf("down insert legacy event %d: %w", r.id, err)
			}
			movedTotal++
		}

		if transcriptCompressionDownAfterBatchHook != nil {
			if err := transcriptCompressionDownAfterBatchHook(int(movedTotal)); err != nil {
				return err
			}
		}

		if len(batch) < transcriptCompressionMoveBatchSize {
			break
		}
	}
	_ = insStmt.Close()

	if movedTotal != totalRows {
		return fmt.Errorf("down row count mismatch before dropping normalized table: moved=%d expected=%d", movedTotal, totalRows)
	}
	var leftoverRows int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events`).Scan(&leftoverRows); err != nil {
		return fmt.Errorf("down check remaining normalized rows: %w", err)
	}
	if leftoverRows != 0 {
		return fmt.Errorf("down found %d unexpected remaining rows in normalized transcript_events", leftoverRows)
	}
	var copiedRows int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events_legacy_tmp`).Scan(&copiedRows); err != nil {
		return fmt.Errorf("down count copied legacy rows: %w", err)
	}
	if copiedRows != totalRows {
		return fmt.Errorf("down copied table count mismatch: copied=%d expected=%d", copiedRows, totalRows)
	}

	if _, err := tx.ExecContext(ctx, `
		DROP TABLE transcript_events;
		DROP TABLE IF EXISTS transcript_storage_meta;
		DROP TABLE IF EXISTS transcript_path_refs;
		DROP TABLE IF EXISTS transcript_session_refs;

		ALTER TABLE transcript_events_legacy_tmp RENAME TO transcript_events;

		CREATE INDEX IF NOT EXISTS idx_transcript_events_session
			ON transcript_events(session_uri, seq);

		CREATE VIRTUAL TABLE IF NOT EXISTS transcript_fts USING fts5(
			text_snippet,
			tool_name,
			files_touched,
			content='transcript_events',
			content_rowid='id'
		);

		CREATE TRIGGER IF NOT EXISTS transcript_events_ai AFTER INSERT ON transcript_events BEGIN
			INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched)
			VALUES (new.id, new.text_snippet, new.tool_name, new.files_touched);
		END;

		CREATE TRIGGER IF NOT EXISTS transcript_events_ad AFTER DELETE ON transcript_events BEGIN
			INSERT INTO transcript_fts(transcript_fts, rowid, text_snippet, tool_name, files_touched)
			VALUES ('delete', old.id, old.text_snippet, old.tool_name, old.files_touched);
		END;

		CREATE TRIGGER IF NOT EXISTS transcript_events_au AFTER UPDATE ON transcript_events BEGIN
			INSERT INTO transcript_fts(transcript_fts, rowid, text_snippet, tool_name, files_touched)
			VALUES ('delete', old.id, old.text_snippet, old.tool_name, old.files_touched);
			INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched)
			VALUES (new.id, new.text_snippet, new.tool_name, new.files_touched);
		END;
	`); err != nil {
		return fmt.Errorf("down finalize legacy schema: %w", err)
	}

	// Populate legacy external-content FTS5 in bounded pages (cursorless first page so
	// explicit non-positive IDs <= 0 are indexed too) and verify exact count + integrity.
	ftsStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched)
		VALUES (?, ?, ?, ?)
	`)
	if err != nil {
		return fmt.Errorf("down prepare legacy fts insert: %w", err)
	}
	defer ftsStmt.Close()

	type ftsItem struct {
		id    int64
		text  string
		tool  string
		files string
	}
	var lastID int64
	hasLastID := false
	ftsIndexedCount := int64(0)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var rows *sql.Rows
		if !hasLastID {
			rows, err = tx.QueryContext(ctx, `
				SELECT id, COALESCE(text_snippet, ''), COALESCE(tool_name, ''), COALESCE(files_touched, '')
				FROM transcript_events
				ORDER BY id ASC
				LIMIT ?
			`, transcriptCompressionFTSBatchSize)
		} else {
			rows, err = tx.QueryContext(ctx, `
				SELECT id, COALESCE(text_snippet, ''), COALESCE(tool_name, ''), COALESCE(files_touched, '')
				FROM transcript_events
				WHERE id > ?
				ORDER BY id ASC
				LIMIT ?
			`, lastID, transcriptCompressionFTSBatchSize)
		}
		if err != nil {
			return fmt.Errorf("down read legacy fts batch: %w", err)
		}
		page := make([]ftsItem, 0, transcriptCompressionFTSBatchSize)
		for rows.Next() {
			var it ftsItem
			if scanErr := rows.Scan(&it.id, &it.text, &it.tool, &it.files); scanErr != nil {
				_ = rows.Close()
				return scanErr
			}
			page = append(page, it)
		}
		if rErr := rows.Err(); rErr != nil {
			_ = rows.Close()
			return rErr
		}
		_ = rows.Close()
		if len(page) == 0 {
			break
		}
		lastID = page[len(page)-1].id
		hasLastID = true
		for _, it := range page {
			if _, err := ftsStmt.ExecContext(ctx, it.id, it.text, it.tool, it.files); err != nil {
				return fmt.Errorf("down insert legacy fts rowid %d: %w", it.id, err)
			}
			ftsIndexedCount++
		}
		if len(page) < transcriptCompressionFTSBatchSize {
			break
		}
	}
	_ = ftsStmt.Close()

	if ftsIndexedCount != movedTotal {
		return fmt.Errorf("down legacy fts row count mismatch: indexed=%d moved=%d", ftsIndexedCount, movedTotal)
	}
	// Use rank=1 on the restored external-content v8 FTS5 table so SQLite validates both
	// index structure and exact agreement with transcript_events external content.
	if _, err := tx.ExecContext(ctx, `INSERT INTO transcript_fts(transcript_fts, rank) VALUES('integrity-check', 1)`); err != nil {
		return fmt.Errorf("down post-migration fts integrity-check: %w", err)
	}

	if err := restoreTranscriptHighWaterTx(ctx, tx, highWaterID); err != nil {
		return fmt.Errorf("down restore sqlite_sequence: %w", err)
	}
	return nil
}

// LegacyDowngradeReport summarizes an atomic single-transaction rollback from normalized
// compressed transcript storage back to the legacy denormalized transcript schema (v8).
type LegacyDowngradeReport struct {
	DecompressedRows int   `json:"decompressedRows"`
	SchemaVersion    int64 `json:"schemaVersion"`
	DBBytesBefore    int64 `json:"dbBytesBefore"`
	DBBytesAfter     int64 `json:"dbBytesAfter"`
	DurationMs       int64 `json:"durationMs"`
}

// requiredTranscriptDowngradeFreeBytes estimates free filesystem bytes required for an
// atomic single-transaction downgrade back to legacy v8, accounting for existing DB+WAL,
// expanded plaintext for compressed snippets, denormalized session_uri/raw_file repetition,
// rebuilt FTS/index overhead, and a bounded safety margin (16 MiB..128 MiB).
func requiredTranscriptDowngradeFreeBytes(ctx context.Context, sqldb *sql.DB, dbPath string) (int64, error) {
	dbBytes := fileSizeOrZero(dbPath) + fileSizeOrZero(dbPath+"-wal")
	var expandedSnippetBytes, repeatedRefBytes int64
	if err := sqldb.QueryRowContext(ctx, `
		SELECT
			COALESCE(SUM(
				CASE WHEN te.snippet_codec != 0 THEN
					MAX(
						CASE WHEN te.raw_len > 4096 THEN 4096 WHEN te.raw_len > 0 THEN te.raw_len ELSE 0 END,
						COALESCE(LENGTH(te.snippet_blob), 0) * 6
					)
				ELSE 0 END
			), 0),
			COALESCE(SUM(
				COALESCE(LENGTH(CAST(sr.session_uri AS BLOB)), 0) +
				COALESCE(LENGTH(CAST(pr.raw_file AS BLOB)), 0)
			), 0)
		FROM transcript_events te
		LEFT JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
		LEFT JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
	`).Scan(&expandedSnippetBytes, &repeatedRefBytes); err != nil {
		return 0, fmt.Errorf("estimate expanded downgrade footprint: %w", err)
	}
	expandedOverhead := expandedSnippetBytes + repeatedRefBytes + (expandedSnippetBytes+repeatedRefBytes)/2
	base := dbBytes + expandedOverhead
	if base <= 0 {
		return 0, nil
	}
	margin := base / 4
	if margin < 16<<20 {
		margin = 16 << 20
	}
	if margin > 128<<20 {
		margin = 128 << 20
	}
	return base + margin, nil
}

func preflightTranscriptDowngradeDiskSpace(ctx context.Context, sqldb *sql.DB, dbPath string) error {
	if dbPath == "" || isInMemoryDBPath(dbPath) {
		return nil
	}
	required, err := requiredTranscriptDowngradeFreeBytes(ctx, sqldb, dbPath)
	if err != nil {
		return err
	}
	if required <= 0 {
		return nil
	}
	avail, err := availableDiskBytesFn(filepath.Dir(dbPath))
	if errors.Is(err, errDiskSpaceUnsupported) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check available disk space before legacy schema downgrade: %w", err)
	}
	if avail < uint64(required) {
		dbBytes := fileSizeOrZero(dbPath) + fileSizeOrZero(dbPath+"-wal")
		return fmt.Errorf("%w: need at least %d bytes free to downgrade %s (compressed db+wal=%d bytes, includes expanded plaintext/refs/WAL estimate), only %d bytes available",
			ErrInsufficientDiskSpace, required, dbPath, dbBytes, avail)
	}
	return nil
}

// DowngradeLegacyTranscriptSchema holds the migration lock while re-verifying schema
// version, checking expanded disk space, and running a single atomic Goose
// DownTo(LegacyWritableReaderSchemaVersion) transaction that decodes compressed snippets
// on the fly while migrating directly to the legacy v8 schema (recycling freed pages
// without pre-mutating v9 in place).
// Operators should stop any upgraded processes sharing state.db first so they do not
// immediately re-migrate the database back to the normalized schema.
func (s *Store) DowngradeLegacyTranscriptSchema(ctx context.Context) (*LegacyDowngradeReport, error) {
	if !s.normalizedTranscripts {
		return nil, errors.New("database is already on a pre-compression transcript schema")
	}

	var report *LegacyDowngradeReport
	err := withMigrationLock(ctx, s.dbPath, func() error {
		norm, err := detectNormalizedTranscriptSchema(ctx, s.sqldb)
		if err != nil {
			return fmt.Errorf("re-check transcript schema under migration lock: %w", err)
		}
		var curVer int64
		if err := s.sqldb.QueryRowContext(ctx, `SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`).Scan(&curVer); err != nil {
			return fmt.Errorf("re-check schema version under migration lock: %w", err)
		}
		if !norm || curVer < transcriptCompressionMigrationVersion {
			s.normalizedTranscripts = false
			return errors.New("database is already on a pre-compression transcript schema")
		}
		if activeBroker := probeActiveMCPBroker(ctx, s.dbPath); activeBroker != nil {
			return fmt.Errorf("cannot downgrade transcript schema while an MCP broker is active on %s (%s); stop it first so it does not race with or re-upgrade the database", s.dbPath, activeBroker.describe())
		}

		if err := preflightTranscriptDowngradeDiskSpace(ctx, s.sqldb, s.dbPath); err != nil {
			return err
		}

		var compressedBefore int
		if err := s.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec != 0`).Scan(&compressedBefore); err != nil {
			return fmt.Errorf("count compressed rows before legacy downgrade: %w", err)
		}

		start := time.Now()
		dbBefore := fileSizeOrZero(s.dbPath)

		provider, err := newGooseProvider(s.sqldb)
		if err != nil {
			return err
		}
		if _, err := provider.DownTo(ctx, LegacyWritableReaderSchemaVersion); err != nil {
			return fmt.Errorf("downgrade transcript schema to v%d: %w", LegacyWritableReaderSchemaVersion, err)
		}
		s.normalizedTranscripts = false
		_, _ = s.sqldb.ExecContext(ctx, `PRAGMA wal_checkpoint(PASSIVE)`)

		report = &LegacyDowngradeReport{
			DecompressedRows: compressedBefore,
			SchemaVersion:    LegacyWritableReaderSchemaVersion,
			DBBytesBefore:    dbBefore,
			DBBytesAfter:     fileSizeOrZero(s.dbPath),
			DurationMs:       time.Since(start).Milliseconds(),
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return report, nil
}
