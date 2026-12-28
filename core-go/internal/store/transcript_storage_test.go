package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func makeCompressibleSnippet(tag string, repeat int) string {
	var b strings.Builder
	b.WriteString("diagnostic payload for ")
	b.WriteString(tag)
	b.WriteString(" at https://example.test/logs/")
	b.WriteString(tag)
	b.WriteByte('\n')
	for i := 0; i < repeat; i++ {
		b.WriteString("repeated telemetry line alpha beta gamma delta epsilon zeta ")
		b.WriteString(tag)
		b.WriteByte('\n')
	}
	return b.String()
}

func openNamedTestStore(t *testing.T, name string) (string, *Store) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), name)
	st, err := Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("Open %s: %v", name, err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return dbPath, st
}

func createLegacyTranscriptDB(t *testing.T, dbPath string, seed func(rawDB *sql.DB)) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		t.Fatal(err)
	}
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	if err := applyMigrationsUpToNoLock(context.Background(), rawDB, dbPath, LegacyWritableReaderSchemaVersion); err != nil {
		t.Fatalf("apply legacy schema: %v", err)
	}
	if seed != nil {
		seed(rawDB)
	}
}

func mustQueryInt64(t *testing.T, db *sql.DB, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := db.QueryRowContext(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return n
}

func mustQuerySchemaVersion(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	return mustQueryInt64(t, db, `SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`)
}

func insertCompressibleBatch(t *testing.T, st *Store, sessionURI, rawFile, tagPrefix string, startSeq, count, repeat int, baseCreatedAt int64) []*TranscriptEvent {
	t.Helper()
	evs := make([]*TranscriptEvent, 0, count)
	for i := 0; i < count; i++ {
		seq := startSeq + i
		evs = append(evs, &TranscriptEvent{
			SessionURI:  sessionURI,
			Seq:         seq,
			Role:        "tool",
			Kind:        "tool_result",
			TextSnippet: makeCompressibleSnippet(fmt.Sprintf("%s_%04d", tagPrefix, seq), repeat),
			RawFile:     rawFile,
			RawOffset:   int64(seq * 1000),
			RawLen:      900,
			CreatedAt:   baseCreatedAt + int64(seq),
		})
	}
	if err := st.InsertTranscriptEventsBatch(context.Background(), evs); err != nil {
		t.Fatal(err)
	}
	return evs
}

func holdExternalWriteLock(t *testing.T, dbPath, probeKey string) func() {
	t.Helper()
	ctx := context.Background()
	writerConn, err := sql.Open("sqlite", "file:"+EscapeSQLiteURIPath(dbPath)+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(500)")
	if err != nil {
		t.Fatal(err)
	}
	tx, err := writerConn.BeginTx(ctx, nil)
	if err != nil {
		_ = writerConn.Close()
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO transcript_storage_meta(key, value) VALUES (?, '1')`, probeKey); err != nil {
		_ = tx.Rollback()
		_ = writerConn.Close()
		t.Fatal(err)
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = tx.Rollback()
			_ = writerConn.Close()
		})
	}
}

func corruptFTSRow(t *testing.T, db *sql.DB, rowID int64, text string) {
	t.Helper()
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `DELETE FROM transcript_fts WHERE rowid = ?`, rowID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched) VALUES (?, ?, '', '')`, rowID, text); err != nil {
		t.Fatal(err)
	}
}

func TestFreshDB_AutoVacuumIncremental_AndUpgradedLegacyPreservesUntilEnabled(t *testing.T) {
	ctx := context.Background()

	// 1. Fresh DB via store.Open starts with auto_vacuum = INCREMENTAL (2).
	_, st1 := openNamedTestStore(t, filepath.Join("fresh-open", "state.db"))
	if name, mode, err := readAutoVacuumMode(ctx, st1.sqldb); err != nil || mode != 2 {
		t.Fatalf("expected fresh Open auto_vacuum=incremental(2), got %s(%d) err=%v", name, mode, err)
	}

	// 2. Fresh DB via OpenForReader also starts with auto_vacuum = INCREMENTAL (2).
	freshReaderPath := filepath.Join(t.TempDir(), "fresh-reader", "state.db")
	st2, rMode, err := OpenForReader(ctx, freshReaderPath, OpenForReaderOpts{})
	if err != nil || rMode != ReaderDBModeRWIndexed {
		t.Fatalf("OpenForReader fresh: mode=%s err=%v", rMode, err)
	}
	if name, mode, err := readAutoVacuumMode(ctx, st2.sqldb); err != nil || mode != 2 {
		_ = st2.Close()
		t.Fatalf("expected fresh OpenForReader auto_vacuum=incremental(2), got %s(%d) err=%v", name, mode, err)
	}
	_ = st2.Close()

	// 3. Legacy v8 DB created without auto_vacuum stays auto_vacuum=none(0) across migration,
	// and switches to incremental(2) when EnableIncrementalVacuum=true runs.
	legacyPath := filepath.Join(t.TempDir(), "legacy-v8", "state.db")
	if err := os.MkdirAll(filepath.Dir(legacyPath), 0o700); err != nil {
		t.Fatal(err)
	}
	rawDB, err := sql.Open("sqlite", legacyPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`PRAGMA auto_vacuum=NONE`); err != nil {
		t.Fatal(err)
	}
	if err := applyMigrationsUpToNoLock(ctx, rawDB, legacyPath, LegacyWritableReaderSchemaVersion); err != nil {
		t.Fatalf("migrate to v8: %v", err)
	}
	_ = rawDB.Close()

	upgraded, err := Open(ctx, legacyPath)
	if err != nil {
		t.Fatalf("upgrade v8->v9: %v", err)
	}
	defer upgraded.Close()
	if name, mode, err := readAutoVacuumMode(ctx, upgraded.sqldb); err != nil || mode != 0 {
		t.Fatalf("expected legacy upgraded DB auto_vacuum=none(0) before vacuum, got %s(%d) err=%v", name, mode, err)
	}
	rep, err := upgraded.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents:         -1,
		EnableIncrementalVacuum: true,
	})
	if err != nil {
		t.Fatalf("EnableIncrementalVacuum: %v", err)
	}
	if !rep.Vacuumed || rep.AutoVacuumMode != "incremental" {
		t.Fatalf("expected vacuumed=true auto_vacuum=incremental, got %+v", rep)
	}
}

func TestTranscriptCompressionMigration_UpgradeMultiPathAndGuardedDown(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "v8-to-v9", "state.db")
	now := time.Now().UnixMilli()
	body1 := makeCompressibleSnippet("multipath_alpha_token", 20)
	body2 := makeCompressibleSnippet("multipath_beta_token", 20)

	createLegacyTranscriptDB(t, dbPath, func(rawDB *sql.DB) {
		if _, err := rawDB.Exec(`
			INSERT INTO sessions (session_uri, driver, ownership, status, capabilities_json, updated_at)
			VALUES ('lap://antigravity/multi-path', 'antigravity', 'observed', 'idle', '{}', ?)
		`, now); err != nil {
			t.Fatal(err)
		}
		if _, err := rawDB.Exec(`
			INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
			VALUES
				('lap://antigravity/multi-path', 't1', 1, 'user', 'message', '', '["a.go"]', ?, '/tmp/file1.jsonl', 0, 100, ?),
				('lap://antigravity/multi-path', 't2', 2, 'assistant', 'message', '', '["b.go"]', ?, '/tmp/file2.jsonl', 100, 120, ?)
		`, body1, now-1000, body2, now); err != nil {
			t.Fatal(err)
		}
	})

	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open v8->v9: %v", err)
	}
	evs, err := st.ListTranscriptEvents(ctx, "lap://antigravity/multi-path")
	if err != nil || len(evs) != 2 {
		t.Fatalf("expected 2 events after upgrade, got len=%d err=%v", len(evs), err)
	}
	if evs[0].RawFile != "/tmp/file1.jsonl" || evs[1].RawFile != "/tmp/file2.jsonl" {
		t.Fatalf("multi-path session mapping broken: %q, %q", evs[0].RawFile, evs[1].RawFile)
	}
	if evs[0].TextSnippet != body1 || evs[1].TextSnippet != body2 {
		t.Fatalf("snippet mismatch after v9 upgrade")
	}

	compRep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: -1})
	if err != nil || compRep.RowsCompressed != 2 {
		t.Fatalf("expected 2 compressed rows, got rep=%+v err=%v", compRep, err)
	}

	// Single-transaction Goose Down to v8 decodes compressed rows directly in one atomic tx.
	provider, err := newGooseProvider(st.sqldb)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.DownTo(ctx, LegacyWritableReaderSchemaVersion); err != nil {
		t.Fatalf("expected atomic single-tx Goose DownTo(8) to decode compressed rows and succeed: %v", err)
	}
	_ = st.Close()

	roSt, mode, err := OpenForReader(ctx, dbPath, OpenForReaderOpts{ReadOnly: true})
	if err != nil || mode != ReaderDBModeROCompat {
		t.Fatalf("open downgraded v8 RO: mode=%s err=%v", mode, err)
	}
	defer roSt.Close()
	if roSt.NormalizedTranscriptSchema() {
		t.Fatalf("downgraded v8 DB must not report normalized schema")
	}
	hits2, err := roSt.SearchTranscripts(ctx, "multipath_beta_token", 5)
	if err != nil || len(hits2) != 1 || hits2[0].TextSnippet != body2 {
		t.Fatalf("expected downgraded v8 FTS hit with intact body, got hits=%+v err=%v", hits2, err)
	}
}

func TestCompactTranscriptSnippets_ResumableAcrossSkippedCJKAndBudget(t *testing.T) {
	ctx := context.Background()
	_, st := openNamedTestStore(t, "resumable.db")

	now := time.Now().UnixMilli()
	_ = st.UpsertSession(ctx, &Session{
		SessionURI: "lap://codex/resume-s1", Driver: "codex", Ownership: "observed", Status: "idle", UpdatedAt: now,
	})

	// Rows 1 & 2: 180 CJK characters each (540 UTF-8 bytes >= 512 MinBytes, < 200 MinChars -> skipped!).
	cjk180 := strings.Repeat("测", 180)
	if len(cjk180) != 540 {
		t.Fatalf("expected 540 bytes, got %d", len(cjk180))
	}
	evs := []*TranscriptEvent{
		{SessionURI: "lap://codex/resume-s1", Seq: 1, Role: "user", Kind: "message", TextSnippet: cjk180, RawFile: "/tmp/r.jsonl", RawOffset: 0, RawLen: 540, CreatedAt: now - 100},
		{SessionURI: "lap://codex/resume-s1", Seq: 2, Role: "assistant", Kind: "message", TextSnippet: cjk180, RawFile: "/tmp/r.jsonl", RawOffset: 540, RawLen: 540, CreatedAt: now - 90},
	}
	for i := 3; i <= 8; i++ {
		prefix, role, kind, ts := "cold_row", "tool", "tool_result", now-int64(80-i)
		if i >= 7 {
			prefix, role, kind, ts = "hot_row", "assistant", "message", now+int64(i)
		}
		evs = append(evs, &TranscriptEvent{
			SessionURI: "lap://codex/resume-s1", Seq: i, Role: role, Kind: kind,
			TextSnippet: makeCompressibleSnippet(fmt.Sprintf("%s_%d", prefix, i), 20),
			RawFile:     "/tmp/r.jsonl", RawOffset: int64(i * 1000), RawLen: 900, CreatedAt: ts,
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}

	// Pass 1: scans the 2 skipped CJK rows and MUST advance cursor past them.
	r1, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 2, MaxRows: 2, BatchSize: 2, Resume: true})
	if err != nil || r1.RowsScanned != 2 || r1.RowsSkipped != 2 || r1.RowsCompressed != 0 || !r1.HasMore || r1.NextAfterID != evs[1].ID {
		t.Fatalf("unexpected pass 1 report: %+v err=%v", r1, err)
	}
	// Pass 2: resumes after evs[1].ID and compresses rows 3 & 4.
	r2, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 2, MaxRows: 2, BatchSize: 2, Resume: true})
	if err != nil || r2.StartAfterID != evs[1].ID || r2.RowsCompressed != 2 || !r2.HasMore || r2.NextAfterID != evs[3].ID {
		t.Fatalf("unexpected pass 2 report: %+v err=%v", r2, err)
	}
	// Pass 3: compresses rows 5 & 6, completes sweep, and resets cursor to 0.
	r3, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 2, MaxRows: 2, BatchSize: 2, Resume: true, IncrementalVacuum: true})
	if err != nil || r3.StartAfterID != evs[3].ID || r3.RowsCompressed != 2 || r3.HasMore || r3.NextAfterID != 0 {
		t.Fatalf("unexpected pass 3 report: %+v err=%v", r3, err)
	}
	if savedCursor, err := readCompactCursor(ctx, st.sqldb); err != nil || savedCursor != 0 {
		t.Fatalf("expected persisted compact cursor reset to 0, got %d err=%v", savedCursor, err)
	}
	if hotComp := mustQueryInt64(t, st.sqldb, `SELECT COUNT(*) FROM transcript_events WHERE id >= ? AND snippet_codec != 0`, evs[6].ID); hotComp != 0 {
		t.Fatalf("hot window rows must remain plaintext, got %d compressed", hotComp)
	}
}

func TestCompactTranscriptSnippets_BudgetGuardAndTimeoutResume(t *testing.T) {
	ctx := context.Background()
	dbPath, st := openNamedTestStore(t, "budget.db")

	if _, err := st.CompactTranscriptSnippets(ctx, CompactOpts{Budget: 50 * time.Millisecond, FullVacuum: true}); err == nil {
		t.Fatalf("expected error combining Budget>0 with FullVacuum")
	}
	if _, err := st.CompactTranscriptSnippets(ctx, CompactOpts{Budget: 50 * time.Millisecond, EnableIncrementalVacuum: true}); err == nil {
		t.Fatalf("expected error combining Budget>0 with EnableIncrementalVacuum")
	}
	insertCompressibleBatch(t, st, "lap://codex/budget-s1", "/tmp/b.jsonl", "budget_item", 1, 20, 25, time.Now().UnixMilli())

	// Hold a concurrent read-only snapshot to ensure budgeted compaction never blocks on TRUNCATE checkpoint.
	roDB, err := sql.Open("sqlite", "file:"+EscapeSQLiteURIPath(dbPath)+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer roDB.Close()
	roTx, err := roDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer roTx.Rollback()
	var cnt int
	if err := roTx.QueryRow(`SELECT COUNT(*) FROM transcript_events`).Scan(&cnt); err != nil {
		t.Fatal(err)
	}

	t0 := time.Now()
	r1, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents: -1, Budget: time.Nanosecond, Resume: true, IncrementalVacuum: true,
	})
	if err != nil || !r1.HasMore || r1.IncrementalVacuumed || r1.Vacuumed || time.Since(t0) > 2*time.Second {
		t.Fatalf("expected immediate budget stop without vacuum, got %+v err=%v elapsed=%v", r1, err, time.Since(t0))
	}

	r2, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents: -1, Budget: 5 * time.Second, BatchSize: 5, Resume: true, IncrementalVacuum: true,
	})
	if err != nil || r2.RowsCompressed != 20 || r2.HasMore {
		t.Fatalf("expected all 20 rows compressed, got %+v err=%v", r2, err)
	}
}

func TestLiteralFallback_ExactASCIILowerParityAcrossPlainMixedColdAndROCompat(t *testing.T) {
	ctx := context.Background()

	seedSession := func(t *testing.T, insertFn func(ev *TranscriptEvent)) {
		t.Helper()
		now := time.Now().UnixMilli()
		pad := strings.Repeat("filler token line for zstd compression eligibility\n", 18)
		insertFn(&TranscriptEvent{
			SessionURI: "lap://codex/unicode-s", Seq: 1, Role: "assistant", Kind: "message",
			TextSnippet: "xÄbc " + pad, RawFile: "/tmp/u.jsonl", RawOffset: 0, RawLen: 100, CreatedAt: now - 5000,
		})
		insertFn(&TranscriptEvent{
			SessionURI: "lap://codex/unicode-s", Seq: 2, Role: "assistant", Kind: "message",
			TextSnippet: "xäbc " + pad, RawFile: "/tmp/u.jsonl", RawOffset: 100, RawLen: 100, CreatedAt: now - 4000,
		})
		// Pre-dedup fetchLimit=max(limit*4, 40) boundary: sess-B is 41st, sess-A has 40 newer matches.
		insertFn(&TranscriptEvent{
			SessionURI: "lap://codex/sess-B", Seq: 1, Role: "assistant", Kind: "message",
			TextSnippet: "cap_probe_needle_xyz " + pad, RawFile: "/tmp/b.jsonl", RawOffset: 0, RawLen: 100, CreatedAt: now - 3000,
		})
		for i := 1; i <= 40; i++ {
			insertFn(&TranscriptEvent{
				SessionURI: "lap://codex/sess-A", Seq: i, Role: "assistant", Kind: "message",
				TextSnippet: fmt.Sprintf("cap_probe_needle_xyz #%d %s", i, pad), RawFile: "/tmp/a.jsonl", RawOffset: int64(i * 100), RawLen: 100, CreatedAt: now - 2000 + int64(i),
			})
		}
	}

	v8Path := filepath.Join(t.TempDir(), "v8-parity.db")
	createLegacyTranscriptDB(t, v8Path, func(rawV8 *sql.DB) {
		seedSession(t, func(ev *TranscriptEvent) {
			if _, err := rawV8.Exec(`
				INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
				VALUES (?, '', ?, ?, ?, '', '', ?, ?, ?, ?, ?)
			`, ev.SessionURI, ev.Seq, ev.Role, ev.Kind, ev.TextSnippet, ev.RawFile, ev.RawOffset, ev.RawLen, ev.CreatedAt); err != nil {
				t.Fatal(err)
			}
		})
	})

	v8Store, mode, err := OpenForReader(ctx, v8Path, OpenForReaderOpts{ReadOnly: true})
	if err != nil || mode != ReaderDBModeROCompat {
		t.Fatalf("open v8 ro_compat: mode=%s err=%v", mode, err)
	}
	defer v8Store.Close()

	_, v9Store := openNamedTestStore(t, "v9-parity.db")
	seedSession(t, func(ev *TranscriptEvent) {
		if err := v9Store.InsertTranscriptEvent(ctx, ev); err != nil {
			t.Fatal(err)
		}
	})

	checkParity := func(label string, cand *Store) {
		t.Helper()
		v8U, err := v8Store.SearchTranscriptsLiteral(ctx, SearchOpts{Query: "äb", Limit: 10})
		if err != nil {
			t.Fatalf("v8 äb: %v", err)
		}
		candU, err := cand.SearchTranscriptsLiteral(ctx, SearchOpts{Query: "äb", Limit: 10})
		if err != nil {
			t.Fatalf("%s äb: %v", label, err)
		}
		if len(v8U) != 1 || len(candU) != 1 || v8U[0].Seq != 2 || candU[0].Seq != 2 {
			t.Fatalf("%s unicode parity mismatch: v8=%d(seq=%v) cand=%d(seq=%v)", label, len(v8U), v8U, len(candU), candU)
		}

		v8Cap, err := v8Store.SearchTranscriptsLiteral(ctx, SearchOpts{Query: "cap_probe_needle_xyz", Limit: 2, MaxHitsPerSession: 1})
		if err != nil {
			t.Fatalf("v8 cap: %v", err)
		}
		candCap, err := cand.SearchTranscriptsLiteral(ctx, SearchOpts{Query: "cap_probe_needle_xyz", Limit: 2, MaxHitsPerSession: 1})
		if err != nil {
			t.Fatalf("%s cap: %v", label, err)
		}
		if len(v8Cap) != 1 || v8Cap[0].SessionURI != "lap://codex/sess-A" {
			t.Fatalf("unexpected v8 cap baseline: %+v", v8Cap)
		}
		if len(candCap) != len(v8Cap) || candCap[0].SessionURI != v8Cap[0].SessionURI || candCap[0].Seq != v8Cap[0].Seq {
			t.Fatalf("%s fetchLimit parity mismatch: v8=%+v cand=%+v", label, v8Cap, candCap)
		}
	}

	checkParity("v9-plaintext", v9Store)
	if _, err := v9Store.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 20}); err != nil {
		t.Fatal(err)
	}
	checkParity("v9-mixed-hot20", v9Store)
	if _, err := v9Store.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: -1}); err != nil {
		t.Fatal(err)
	}
	checkParity("v9-all-compressed", v9Store)
}

func TestCodexUpgradeCAS_Reattribute_AndDecompressCAS_OnCompressedRows(t *testing.T) {
	ctx := context.Background()
	_, st := openNamedTestStore(t, "codex-cas.db")

	now := time.Now().UnixMilli()
	oldURI, childURI, rollout := "lap://codex/parent-1", "lap://codex/child-1", "/tmp/rollout-cas.jsonl"
	_ = st.UpsertSession(ctx, &Session{SessionURI: oldURI, Driver: "codex", Ownership: "observed", Status: "idle", UpdatedAt: now})
	_ = st.UpsertSession(ctx, &Session{SessionURI: childURI, Driver: "codex", Ownership: "observed", Status: "idle", UpdatedAt: now})

	oldText := makeCompressibleSnippet("legacy_codex_placeholder_token", 18)
	newText := makeCompressibleSnippet("upgraded_codex_real_output_token", 18)
	ev := &TranscriptEvent{
		SessionURI: oldURI, TurnID: "t1", Seq: 1, Role: "tool", Kind: "tool_result",
		ToolName: "exec", TextSnippet: oldText, RawFile: rollout, RawOffset: 0, RawLen: 500, CreatedAt: now,
	}
	src := &TranscriptSource{
		SourceID: "codex:jsonl:" + rollout, Driver: "codex", SessionURI: oldURI,
		SourceKind: "jsonl", Locator: rollout, CursorToken: "500", MtimeMs: now,
	}
	if _, err := st.CommitTranscriptDelta(ctx, nil, src, []*TranscriptEvent{ev}); err != nil {
		t.Fatal(err)
	}
	if rep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: -1}); err != nil || rep.RowsCompressed != 1 {
		t.Fatalf("expected 1 compressed row, got %+v err=%v", rep, err)
	}

	// 1. Wrong OldTextSnippet must fail with ErrCodexUpgradeConflict.
	_, err := st.CommitCodexInPlaceUpgradeBatch(ctx, CodexUpgradeCommitReq{
		SourceID: src.SourceID, ExpectedSessionURI: oldURI, ExpectedLocator: rollout,
		SnapshotCursor: 500, NextUpgradeOffset: 500,
		Updates: []CodexEventUpgrade{{
			ID: ev.ID, SessionURI: oldURI, RawFile: rollout, RawOffset: 0, RawLen: 500,
			OldTextSnippet: "wrong old text", NewTextSnippet: newText,
		}},
	})
	if err != ErrCodexUpgradeConflict {
		t.Fatalf("expected ErrCodexUpgradeConflict, got %v", err)
	}

	// 2. Matching decoded OldTextSnippet succeeds on compressed row and updates FTS atomically.
	updated, err := st.CommitCodexInPlaceUpgradeBatch(ctx, CodexUpgradeCommitReq{
		SourceID: src.SourceID, ExpectedSessionURI: oldURI, ExpectedLocator: rollout,
		SnapshotCursor: 500, NextUpgradeOffset: 500,
		Updates: []CodexEventUpgrade{{
			ID: ev.ID, SessionURI: oldURI, RawFile: rollout, RawOffset: 0, RawLen: 500,
			OldTextSnippet: oldText, NewTextSnippet: newText,
		}},
	})
	if err != nil || updated != 1 {
		t.Fatalf("CommitCodexInPlaceUpgradeBatch on compressed row failed: updated=%d err=%v", updated, err)
	}
	if hits, err := st.SearchTranscripts(ctx, "legacy_codex_placeholder_token", 5); err != nil || len(hits) != 0 {
		t.Fatalf("old token must be gone from FTS, got %+v err=%v", hits, err)
	}
	if hits, err := st.SearchTranscripts(ctx, "upgraded_codex_real_output_token", 5); err != nil || len(hits) != 1 || hits[0].TextSnippet != newText {
		t.Fatalf("new token must match in FTS with decoded body, got %+v err=%v", hits, err)
	}

	// 3. ReattributeCodexSourceAtomic deletes compressed row + FTS without decompressing and inserts child events.
	childText := makeCompressibleSnippet("reattributed_child_token", 16)
	nextSrc := &TranscriptSource{
		SourceID: src.SourceID, Driver: "codex", SessionURI: childURI,
		SourceKind: "jsonl", Locator: rollout, CursorToken: "500", MtimeMs: now + 1,
	}
	if _, err := st.ReattributeCodexSourceAtomic(ctx, oldURI, "500", nextSrc, []*TranscriptEvent{{
		SessionURI: childURI, TurnID: "tc1", Seq: 1, Role: "assistant", Kind: "message",
		TextSnippet: childText, RawFile: rollout, RawOffset: 0, RawLen: 500, CreatedAt: now + 1,
	}}); err != nil {
		t.Fatalf("ReattributeCodexSourceAtomic: %v", err)
	}
	if hits, err := st.SearchTranscripts(ctx, "upgraded_codex_real_output_token", 5); err != nil || len(hits) != 0 {
		t.Fatalf("old session token must be purged from FTS on reattribution, got %+v err=%v", hits, err)
	}
	if hits, err := st.SearchTranscripts(ctx, "reattributed_child_token", 5); err != nil || len(hits) != 1 || hits[0].SessionURI != childURI {
		t.Fatalf("child token must be indexed after reattribution, got %+v err=%v", hits, err)
	}
	if vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{}); err != nil || !vRep.OK {
		t.Fatalf("post-reattribute FTS verify failed: %+v err=%v", vRep, err)
	}

	// 4. DecompressAllTranscriptSnippets uses old-blob CAS.
	if _, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: -1}); err != nil {
		t.Fatal(err)
	}
	var targetID int64
	var curBlob []byte
	if err := st.sqldb.QueryRowContext(ctx, `SELECT id, snippet_blob FROM transcript_events WHERE snippet_codec = 1 LIMIT 1`).Scan(&targetID, &curBlob); err != nil {
		t.Fatal(err)
	}
	newerText := makeCompressibleSnippet("concurrent_codex_newer_blob", 16)
	_, _, newerBlob, err := encodeSnippetZstd(newerText, CompressionLevelFast, 200, 512, 32)
	if err != nil || len(newerBlob) == 0 {
		t.Fatalf("encode newerBlob: %v", err)
	}
	if _, err := st.sqldb.ExecContext(ctx, `UPDATE transcript_events SET snippet_blob = ? WHERE id = ?`, newerBlob, targetID); err != nil {
		t.Fatal(err)
	}
	res, err := st.sqldb.ExecContext(ctx, `UPDATE transcript_events SET snippet_codec = 0, text_snippet = 'STALE', snippet_blob = NULL WHERE id = ? AND snippet_codec = 1 AND snippet_blob = ?`, targetID, curBlob)
	if err != nil {
		t.Fatal(err)
	}
	if aff, _ := res.RowsAffected(); aff != 0 {
		t.Fatalf("stale blob CAS must affect 0 rows, got %d", aff)
	}
	if n, err := st.DecompressAllTranscriptSnippets(ctx, 10); err != nil || n != 1 {
		t.Fatalf("DecompressAllTranscriptSnippets: n=%d err=%v", n, err)
	}
	if evsAfter, err := st.ListTranscriptEvents(ctx, childURI); err != nil || len(evsAfter) != 1 || evsAfter[0].TextSnippet != newerText {
		t.Fatalf("expected newerText preserved after decompress, got %+v err=%v", evsAfter, err)
	}
}

func TestInspectSummary_LazyDecodeMatchesPlaintext(t *testing.T) {
	ctx := context.Background()
	_, st := openNamedTestStore(t, "summary-lazy.db")

	now := time.Now().UnixMilli()
	uri := "lap://antigravity/lazy-sum"
	_ = st.UpsertSession(ctx, &Session{SessionURI: uri, Driver: "antigravity", Ownership: "observed", Status: "idle", UpdatedAt: now})

	firstUser := "FIRST_USER_SUMMARY_PROMPT " + makeCompressibleSnippet("u1", 16)
	midTool := makeCompressibleSnippet("mid_tool_payload", 20)
	lastAsst := "LAST_ASSISTANT_SUMMARY_REPLY " + makeCompressibleSnippet("a_last", 16)

	if err := st.InsertTranscriptEventsBatch(ctx, []*TranscriptEvent{
		{SessionURI: uri, Seq: 1, Role: "user", Kind: "message", TextSnippet: firstUser, FilesTouched: `["main.go"]`, RawFile: "/tmp/s.jsonl", RawOffset: 0, RawLen: 100, CreatedAt: now - 300},
		{SessionURI: uri, Seq: 2, Role: "assistant", Kind: "tool_call", ToolName: "run_command", TextSnippet: midTool, FilesTouched: `["store.go"]`, RawFile: "/tmp/s.jsonl", RawOffset: 100, RawLen: 100, CreatedAt: now - 200},
		{SessionURI: uri, Seq: 3, Role: "tool", Kind: "error", TextSnippet: midTool, RawFile: "/tmp/s.jsonl", RawOffset: 200, RawLen: 100, CreatedAt: now - 100},
		{SessionURI: uri, Seq: 4, Role: "assistant", Kind: "message", TextSnippet: lastAsst, RawFile: "/tmp/s.jsonl", RawOffset: 300, RawLen: 100, CreatedAt: now},
	}); err != nil {
		t.Fatal(err)
	}

	before, err := st.InspectTranscriptWithOpts(ctx, InspectTranscriptOpts{SessionURI: uri, View: "summary"})
	if err != nil {
		t.Fatalf("summary before compact: %v", err)
	}
	if compRep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: -1}); err != nil || compRep.RowsCompressed != 4 {
		t.Fatalf("expected all 4 rows compressed, got %+v err=%v", compRep, err)
	}
	after, err := st.InspectTranscriptWithOpts(ctx, InspectTranscriptOpts{SessionURI: uri, View: "summary"})
	if err != nil {
		t.Fatalf("summary after compact: %v", err)
	}
	for _, key := range []string{"firstUser", "lastAssistant", "eventCount", "toolCalls", "errors", "totalFiles"} {
		if fmt.Sprint(before[key]) != fmt.Sprint(after[key]) {
			t.Fatalf("summary field %q mismatch: before=%v after=%v", key, before[key], after[key])
		}
	}
	if !strings.HasPrefix(fmt.Sprint(after["firstUser"]), "FIRST_USER_SUMMARY_PROMPT") {
		t.Fatalf("expected decoded firstUser, got %v", after["firstUser"])
	}
	if !strings.HasPrefix(fmt.Sprint(after["lastAssistant"]), "LAST_ASSISTANT_SUMMARY_REPLY") {
		t.Fatalf("expected decoded lastAssistant, got %v", after["lastAssistant"])
	}
}

func TestVerifyTranscriptFTSConsistency_DetectsAllFaultsAndRebuilds(t *testing.T) {
	ctx := context.Background()
	_, st := openNamedTestStore(t, "fts-verify.db")

	now := time.Now().UnixMilli()
	uri := "lap://codex/verify-s1"
	_ = st.UpsertSession(ctx, &Session{SessionURI: uri, Driver: "codex", Ownership: "observed", Status: "idle", UpdatedAt: now})

	row4Text := makeCompressibleSnippet("dense_cjk_测试_token", 45)
	if len(row4Text) > 4096 {
		row4Text = row4Text[:4096]
	}
	evs := []*TranscriptEvent{
		{SessionURI: uri, Seq: 1, Role: "user", Kind: "message", TextSnippet: "w01 w02 w03 w04 w05 w06 w07 w08 w09 w10 w11 w12 w13 w14 w15 w16 w17 w18 w19 w20", RawFile: "/tmp/v.jsonl", RawOffset: 0, RawLen: 100, CreatedAt: now - 40},
		{SessionURI: uri, Seq: 2, Role: "assistant", Kind: "message", TextSnippet: "alpha beta gamma delta", RawFile: "/tmp/v.jsonl", RawOffset: 100, RawLen: 100, CreatedAt: now - 30},
		{SessionURI: uri, Seq: 3, Role: "assistant", Kind: "message", TextSnippet: "echo echo foxtrot", RawFile: "/tmp/v.jsonl", RawOffset: 200, RawLen: 100, CreatedAt: now - 20},
		{SessionURI: uri, Seq: 4, Role: "tool", Kind: "tool_result", TextSnippet: row4Text, RawFile: "/tmp/v.jsonl", RawOffset: 300, RawLen: 4096, CreatedAt: now - 10},
	}
	if err := st.InsertTranscriptEventsBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: -1}); err != nil {
		t.Fatal(err)
	}

	if cleanRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{}); err != nil || !cleanRep.OK || cleanRep.CheckedRows != 4 {
		t.Fatalf("expected clean full verify OK, got %+v err=%v", cleanRep, err)
	}

	// Fault 1: wrong tail term (15th token replaced); Fault 2: inverted phrase; Fault 3: frequency shift.
	corruptFTSRow(t, st.sqldb, evs[0].ID, "w01 w02 w03 w04 w05 w06 w07 w08 w09 w10 w11 w12 w13 w14 WRONG15 w16 w17 w18 w19 w20")
	if f1, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{}); err != nil || f1.OK || f1.MismatchedRows != 1 {
		t.Fatalf("expected tail-term mismatch caught, got %+v err=%v", f1, err)
	}
	corruptFTSRow(t, st.sqldb, evs[1].ID, "beta alpha gamma delta")
	if f2, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{}); err != nil || f2.OK || f2.MismatchedRows != 2 {
		t.Fatalf("expected inverted-phrase mismatch caught (total 2), got %+v err=%v", f2, err)
	}
	corruptFTSRow(t, st.sqldb, evs[2].ID, "echo foxtrot foxtrot")
	if f3, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{}); err != nil || f3.OK || f3.MismatchedRows != 3 {
		t.Fatalf("expected frequency-shift mismatch caught (total 3), got %+v err=%v", f3, err)
	}

	// Fault 4: missing row; Fault 5: orphan/residual row.
	_, _ = st.sqldb.ExecContext(ctx, `DELETE FROM transcript_fts WHERE rowid = ?`, evs[3].ID)
	_, _ = st.sqldb.ExecContext(ctx, `INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched) VALUES (999999, 'ghost residual token', '', '')`)
	if fAll, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{}); err != nil || fAll.OK || fAll.MissingRows != 1 || fAll.OrphanRows != 1 || fAll.MismatchedRows != 3 {
		t.Fatalf("expected missing=1 orphan=1 mismatched=3, got %+v err=%v", fAll, err)
	}

	// Go-driven rebuild fixes ALL 5 faults cleanly from compressed + plaintext rows.
	if rbRep, err := st.RebuildTranscriptFTS(ctx); err != nil || rbRep.RowsIndexed != 4 {
		t.Fatalf("RebuildTranscriptFTS: %+v err=%v", rbRep, err)
	}
	if afterRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{}); err != nil || !afterRep.OK || afterRep.MissingRows != 0 || afterRep.OrphanRows != 0 || afterRep.MismatchedRows != 0 {
		t.Fatalf("expected clean verify after rebuild, got %+v err=%v", afterRep, err)
	}
	if hits, err := st.SearchTranscripts(ctx, "dense_cjk_测试_token", 5); err != nil || len(hits) != 1 {
		t.Fatalf("expected compressed row searchable after rebuild, got %+v err=%v", hits, err)
	}
}

func TestCompactTranscriptSnippets_BudgetedRespectsExternalWriteLockAndResumes(t *testing.T) {
	ctx := context.Background()
	dbPath, st := openNamedTestStore(t, "write-lock-budget.db")
	insertCompressibleBatch(t, st, "lap://codex/lock-s1", "/tmp/lb.jsonl", "lock_budget", 1, 10, 20, time.Now().UnixMilli())

	// 1. External write lock held: budgeted compaction yields within budget instead of waiting 10s.
	release1 := holdExternalWriteLock(t, dbPath, "external_lock_probe")
	t0 := time.Now()
	r1, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents: -1, Budget: 150 * time.Millisecond, BatchSize: 5, Resume: true, IncrementalVacuum: true,
	})
	release1()
	if err != nil || !r1.LockBusyStopped || !r1.HasMore || r1.RowsCompressed != 0 || r1.IncrementalVacuumed || time.Since(t0) > 1500*time.Millisecond {
		t.Fatalf("expected budgeted yield under external write lock, got %+v err=%v elapsed=%v", r1, err, time.Since(t0))
	}
	if restoredBusy := mustQueryInt64(t, st.sqldb, `PRAGMA busy_timeout`); restoredBusy < 5000 {
		t.Fatalf("expected busy_timeout restored (>=5000ms), got %d", restoredBusy)
	}

	// 2. Small-DB / no-candidate edge case: hotCutoffID=0, saved=0 -> zero writes, instant return under lock.
	release2 := holdExternalWriteLock(t, dbPath, "external_lock_probe_2")
	tSmall := time.Now()
	rSmall, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 5000, Budget: 150 * time.Millisecond, Resume: true})
	release2()
	if err != nil || rSmall.LockBusyStopped || rSmall.HasMore || time.Since(tSmall) > 500*time.Millisecond {
		t.Fatalf("expected zero-write instant return on small DB with cursor=0, got %+v err=%v elapsed=%v", rSmall, err, time.Since(tSmall))
	}

	// 3. Non-zero stale cursor reset under external write lock yields within budget.
	if err := writeCompactCursor(ctx, st.sqldb, 99999); err != nil {
		t.Fatal(err)
	}
	release3 := holdExternalWriteLock(t, dbPath, "external_lock_probe_3")
	tStale := time.Now()
	rStale, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 5000, Budget: 150 * time.Millisecond, Resume: true})
	release3()
	if err != nil || !rStale.LockBusyStopped || time.Since(tStale) > 1500*time.Millisecond {
		t.Fatalf("expected budgeted yield on non-zero cursor reset under lock, got %+v err=%v elapsed=%v", rStale, err, time.Since(tStale))
	}
	if _, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 5000, Resume: true}); err != nil {
		t.Fatal(err)
	}

	// 4. Resume after lock release completes all 10 rows with intact FTS.
	r2, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents: -1, Budget: 5 * time.Second, BatchSize: 5, Resume: true, IncrementalVacuum: true,
	})
	if err != nil || r2.RowsCompressed != 10 || r2.HasMore || r2.LockBusyStopped {
		t.Fatalf("expected all 10 rows compressed on resume, got %+v err=%v", r2, err)
	}
	if vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{}); err != nil || !vRep.OK {
		t.Fatalf("FTS verify failed after lock-resume compaction: %+v err=%v", vRep, err)
	}
}

func TestConcurrentStore_Compact_CodexUpgrade_Reattribute_And_Decompress(t *testing.T) {
	ctx := context.Background()
	dbPath, st1 := openNamedTestStore(t, "concurrent-store.db")
	st2, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	now := time.Now().UnixMilli()
	upURI, upFile := "lap://codex/conc-upgrade", "/tmp/conc-upgrade.jsonl"
	parentURI, childURI, reFile := "lap://codex/conc-parent", "lap://codex/conc-child", "/tmp/conc-reattrib.jsonl"
	for _, uri := range []string{upURI, parentURI, childURI} {
		_ = st1.UpsertSession(ctx, &Session{SessionURI: uri, Driver: "codex", Ownership: "observed", Status: "idle", UpdatedAt: now})
	}

	const upCount, reCount = 24, 12
	upOldTexts := make([]string, upCount)
	upNewTexts := make([]string, upCount)
	upEvs := make([]*TranscriptEvent, upCount)
	for i := 0; i < upCount; i++ {
		upOldTexts[i] = makeCompressibleSnippet(fmt.Sprintf("conc_old_up_%02d", i), 18)
		upNewTexts[i] = makeCompressibleSnippet(fmt.Sprintf("conc_new_up_%02d", i), 18)
		upEvs[i] = &TranscriptEvent{
			SessionURI: upURI, TurnID: fmt.Sprintf("u%d", i), Seq: i + 1,
			Role: "tool", Kind: "tool_result", ToolName: "exec",
			TextSnippet: upOldTexts[i], RawFile: upFile, RawOffset: int64(i * 1000), RawLen: 800, CreatedAt: now - 1000 + int64(i),
		}
	}
	upSrc := &TranscriptSource{
		SourceID: "codex:jsonl:" + upFile, Driver: "codex", SessionURI: upURI,
		SourceKind: "jsonl", Locator: upFile, CursorToken: fmt.Sprintf("%d", upCount*1000), MtimeMs: now,
	}
	if _, err := st1.CommitTranscriptDelta(ctx, nil, upSrc, upEvs); err != nil {
		t.Fatal(err)
	}

	reOldEvs := make([]*TranscriptEvent, reCount)
	reChildEvs := make([]*TranscriptEvent, reCount)
	for i := 0; i < reCount; i++ {
		reOldEvs[i] = &TranscriptEvent{
			SessionURI: parentURI, TurnID: fmt.Sprintf("p%d", i), Seq: i + 1, Role: "tool", Kind: "tool_result", ToolName: "exec",
			TextSnippet: makeCompressibleSnippet(fmt.Sprintf("conc_polluted_parent_%02d", i), 18),
			RawFile:     reFile, RawOffset: int64(i * 1000), RawLen: 800, CreatedAt: now - 500 + int64(i),
		}
		reChildEvs[i] = &TranscriptEvent{
			SessionURI: childURI, TurnID: fmt.Sprintf("c%d", i), Seq: i + 1, Role: "tool", Kind: "tool_result", ToolName: "exec",
			TextSnippet: makeCompressibleSnippet(fmt.Sprintf("conc_clean_child_%02d", i), 18),
			RawFile:     reFile, RawOffset: int64(i * 1000), RawLen: 800, CreatedAt: now + int64(i),
		}
	}
	reSrc := &TranscriptSource{
		SourceID: "codex:jsonl:" + reFile, Driver: "codex", SessionURI: parentURI,
		SourceKind: "jsonl", Locator: reFile, CursorToken: fmt.Sprintf("%d", reCount*1000), MtimeMs: now,
	}
	if _, err := st1.CommitTranscriptDelta(ctx, nil, reSrc, reOldEvs); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 4)

	wg.Add(1)
	go func() {
		defer wg.Done()
		for round := 0; round < 4; round++ {
			if _, err := st1.CompactTranscriptSnippets(ctx, CompactOpts{
				HotWindowEvents: -1, BatchSize: 4, Budget: 2 * time.Second, Resume: true,
			}); err != nil && !IsSQLiteBusyError(err) {
				errCh <- fmt.Errorf("compact round %d: %w", round, err)
				return
			}
			if _, err := st1.DecompressAllTranscriptSnippets(ctx, 4); err != nil && !IsSQLiteBusyError(err) && !strings.Contains(err.Error(), "decompress incomplete") {
				errCh <- fmt.Errorf("decompress round %d: %w", round, err)
				return
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		var prevMarker *TranscriptSource
		for startIdx := 0; startIdx < upCount; startIdx += 4 {
			endIdx := min(startIdx+4, upCount)
			updates := make([]CodexEventUpgrade, 0, endIdx-startIdx)
			for i := startIdx; i < endIdx; i++ {
				updates = append(updates, CodexEventUpgrade{
					ID: upEvs[i].ID, SessionURI: upURI, RawFile: upFile,
					RawOffset: upEvs[i].RawOffset, RawLen: upEvs[i].RawLen,
					OldTextSnippet: upOldTexts[i], NewTextSnippet: upNewTexts[i],
				})
			}
			var commitErr error
			for attempt := 0; attempt < 20; attempt++ {
				_, commitErr = st2.CommitCodexInPlaceUpgradeBatch(ctx, CodexUpgradeCommitReq{
					SourceID: upSrc.SourceID, ExpectedSessionURI: upURI, ExpectedLocator: upFile,
					SnapshotCursor: int64(upCount * 1000), PrevMarker: prevMarker,
					NextUpgradeOffset: int64(endIdx * 1000), Updates: updates,
				})
				if commitErr == nil || !IsSQLiteBusyError(commitErr) {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			if commitErr != nil {
				errCh <- fmt.Errorf("codex upgrade batch %d..%d: %w", startIdx, endIdx, commitErr)
				return
			}
			stState, sErr := st2.GetCodexUpgradeSourceState(ctx, upFile)
			if sErr != nil {
				errCh <- fmt.Errorf("reload codex marker: %w", sErr)
				return
			}
			prevMarker = stState.Marker
		}

		nextChildSrc := &TranscriptSource{
			SourceID: reSrc.SourceID, Driver: "codex", SessionURI: childURI,
			SourceKind: "jsonl", Locator: reFile, CursorToken: fmt.Sprintf("%d", reCount*1000), MtimeMs: now + 10,
		}
		var reErr error
		for attempt := 0; attempt < 20; attempt++ {
			_, reErr = st2.ReattributeCodexSourceAtomic(ctx, parentURI, reSrc.CursorToken, nextChildSrc, reChildEvs)
			if reErr == nil || !IsSQLiteBusyError(reErr) {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if reErr != nil {
			errCh <- fmt.Errorf("reattribute: %w", reErr)
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if _, err := st1.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: -1, BatchSize: 8}); err != nil {
		t.Fatalf("final compact: %v", err)
	}
	gotUp, err := st1.ListTranscriptEvents(ctx, upURI)
	if err != nil || len(gotUp) != upCount {
		t.Fatalf("expected %d upgraded events, got %d err=%v", upCount, len(gotUp), err)
	}
	for i := 0; i < upCount; i++ {
		if gotUp[i].TextSnippet != upNewTexts[i] {
			t.Fatalf("upgraded event %d lost new text after concurrent compact/decompress", i)
		}
	}
	if gotParent, err := st1.ListTranscriptEvents(ctx, parentURI); err != nil || len(gotParent) != 0 {
		t.Fatalf("expected 0 parent events after reattribution, got %d err=%v", len(gotParent), err)
	}
	if gotChild, err := st1.ListTranscriptEvents(ctx, childURI); err != nil || len(gotChild) != reCount {
		t.Fatalf("expected %d child events after reattribution, got %d err=%v", reCount, len(gotChild), err)
	}
	if hits, err := st1.SearchTranscripts(ctx, "conc_polluted_parent_00", 5); err != nil || len(hits) != 0 {
		t.Fatalf("polluted parent token still in FTS: %+v err=%v", hits, err)
	}
	assertSearchableTokens(t, st1, "conc_new_up_23", "conc_clean_child_11")
	if vRep, err := st1.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{}); err != nil || !vRep.OK {
		t.Fatalf("post-concurrency full FTS verification failed: %+v err=%v", vRep, err)
	}
}

func TestTranscriptCompressionMigration_MidMigrationFailureRollsBackCleanly(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "mid-fail-v8.db")
	now := time.Now().UnixMilli()
	const totalRows = 4500 // spans 3 batches of 2,000 rows

	createLegacyTranscriptDB(t, dbPath, func(rawDB *sql.DB) {
		tx, err := rawDB.Begin()
		if err != nil {
			t.Fatal(err)
		}
		stmt, err := tx.Prepare(`
			INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
			VALUES (?, '', ?, 'tool', 'tool_result', 'exec', '', ?, '/tmp/midfail.jsonl', ?, 900, ?)
		`)
		if err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= totalRows; i++ {
			if _, err := stmt.Exec("lap://codex/midfail", i, fmt.Sprintf("midfail_tok_%04d batch move payload", i), int64(i*1000), now+int64(i)); err != nil {
				t.Fatal(err)
			}
		}
		_ = stmt.Close()
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	})

	injectedErr := errors.New("injected mid-migration crash after batch 1")
	origHook := transcriptCompressionAfterBatchHook
	transcriptCompressionAfterBatchHook = func(movedRows int) error {
		if movedRows >= transcriptCompressionMoveBatchSize {
			return injectedErr
		}
		return nil
	}
	defer func() { transcriptCompressionAfterBatchHook = origHook }()

	if st, err := Open(ctx, dbPath); err == nil {
		_ = st.Close()
		t.Fatalf("expected Open to fail with injected mid-migration error")
	} else if !errors.Is(err, injectedErr) {
		t.Fatalf("expected injectedErr, got %v", err)
	}

	// Verify full rollback: schema v8, all 4,500 rows intact, no leftover v9 tables.
	checkDB, err := sql.Open("sqlite", "file:"+EscapeSQLiteURIPath(dbPath)+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	if ver := mustQuerySchemaVersion(t, checkDB); ver != LegacyWritableReaderSchemaVersion {
		_ = checkDB.Close()
		t.Fatalf("expected schema version still 8 after rollback, got %d", ver)
	}
	if cnt := mustQueryInt64(t, checkDB, `SELECT COUNT(*) FROM transcript_events`); cnt != totalRows {
		_ = checkDB.Close()
		t.Fatalf("expected all %d legacy rows intact after rollback, got %d", totalRows, cnt)
	}
	if leftover := mustQueryInt64(t, checkDB, `SELECT COUNT(*) FROM sqlite_master WHERE name IN ('transcript_events_normalized_tmp', 'transcript_session_refs')`); leftover != 0 {
		_ = checkDB.Close()
		t.Fatalf("expected no leftover v9 tables after rollback, got %d", leftover)
	}
	_ = checkDB.Close()

	roSt, mode, err := OpenForReader(ctx, dbPath, OpenForReaderOpts{ReadOnly: true})
	if err != nil || mode != ReaderDBModeROCompat {
		t.Fatalf("open rolled-back v8 RO: mode=%s err=%v", mode, err)
	}
	assertSearchableTokens(t, roSt, "midfail_tok_0001", "midfail_tok_2000", "midfail_tok_4500")
	_ = roSt.Close()

	// Clear fault hook and retry Open -> upgrades cleanly to v9 with full FTS consistency.
	transcriptCompressionAfterBatchHook = nil
	upgraded, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("retry Open after rollback: %v", err)
	}
	defer upgraded.Close()
	if !upgraded.NormalizedTranscriptSchema() {
		t.Fatalf("expected v9 normalized schema after retry")
	}
	if vRep, err := upgraded.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{SampleLimit: 200}); err != nil || !vRep.OK || vRep.TotalEvents != totalRows || vRep.TotalFTSDocs != totalRows {
		t.Fatalf("post-retry FTS verification failed: %+v err=%v", vRep, err)
	}
	assertSearchableTokens(t, upgraded, "midfail_tok_0001", "midfail_tok_2000", "midfail_tok_2001", "midfail_tok_4500")
}

func TestTranscriptCompressionMigration_LowDiskSpacePreflightProtectsLegacy(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "low-disk-v8.db")
	createLegacyTranscriptDB(t, dbPath, func(rawDB *sql.DB) {
		if _, err := rawDB.Exec(`
			INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
			VALUES ('lap://codex/lowdisk', 't1', 1, 'user', 'message', '', '', 'lowdisk_guard_token', '/tmp/ld.jsonl', 0, 19, ?)
		`, time.Now().UnixMilli()); err != nil {
			t.Fatal(err)
		}
	})

	origAvail := availableDiskBytesFn
	availableDiskBytesFn = func(string) (uint64, error) { return 1024, nil }
	defer func() { availableDiskBytesFn = origAvail }()

	if st, err := Open(ctx, dbPath); err == nil {
		_ = st.Close()
		t.Fatalf("expected ErrInsufficientDiskSpace on low disk")
	} else if !errors.Is(err, ErrInsufficientDiskSpace) {
		t.Fatalf("expected ErrInsufficientDiskSpace, got %v", err)
	}

	roSt, mode, err := OpenForReader(ctx, dbPath, OpenForReaderOpts{ReadOnly: true})
	if err != nil || mode != ReaderDBModeROCompat {
		t.Fatalf("expected v8 ro_compat after preflight rejection, got mode=%s err=%v", mode, err)
	}
	assertSearchableTokens(t, roSt, "lowdisk_guard_token")
	_ = roSt.Close()

	availableDiskBytesFn = origAvail
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open after restoring disk space: %v", err)
	}
	defer st.Close()
	if !st.NormalizedTranscriptSchema() {
		t.Fatalf("expected v9 after restoring disk space")
	}
}

func TestTranscriptCompressionMigration_HighWaterSequence_EmptyDeletedTailNonPositiveIDsAndDirectCompress(t *testing.T) {
	ctx := context.Background()

	t.Run("empty_table", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "empty-v8.db")
		createLegacyTranscriptDB(t, dbPath, nil)

		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("Open empty v8->v9: %v", err)
		}
		defer st.Close()
		ev := &TranscriptEvent{
			SessionURI: "lap://codex/empty", Seq: 1, Role: "user", Kind: "message",
			TextSnippet: "first_after_empty", RawFile: "/tmp/e.jsonl", RawOffset: 0, RawLen: 17, CreatedAt: time.Now().UnixMilli(),
		}
		if err := st.InsertTranscriptEvent(ctx, ev); err != nil || ev.ID != 1 {
			t.Fatalf("expected first inserted ID=1 on empty table, got %d err=%v", ev.ID, err)
		}
	})

	t.Run("deleted_tail_preserves_highwater_up_and_down", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "deleted-tail-v8.db")
		now := time.Now().UnixMilli()
		createLegacyTranscriptDB(t, dbPath, func(rawDB *sql.DB) {
			for i := 1; i <= 10; i++ {
				if _, err := rawDB.Exec(`
					INSERT INTO transcript_events (session_uri, seq, role, kind, text_snippet, raw_file, raw_offset, raw_len, created_at)
					VALUES ('lap://codex/tail', ?, 'user', 'message', ?, '/tmp/t.jsonl', ?, 10, ?)
				`, i, fmt.Sprintf("tail_msg_%d", i), i*10, now+int64(i)); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := rawDB.Exec(`DELETE FROM transcript_events WHERE id > 5`); err != nil {
				t.Fatal(err)
			}
		})

		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("Open deleted-tail v8->v9: %v", err)
		}
		defer st.Close()
		ev := &TranscriptEvent{
			SessionURI: "lap://codex/tail", Seq: 11, Role: "user", Kind: "message",
			TextSnippet: "after_deleted_tail", RawFile: "/tmp/t.jsonl", RawOffset: 110, RawLen: 18, CreatedAt: now + 11,
		}
		if err := st.InsertTranscriptEvent(ctx, ev); err != nil || ev.ID != 11 {
			t.Fatalf("expected next ID=11 preserving deleted-tail high-water mark 10, got %d err=%v", ev.ID, err)
		}

		// Delete row 11 too (leaving max(id)=5, seq=11), then test DownTo(8) also preserves seq=11.
		if _, err := st.sqldb.ExecContext(ctx, `DELETE FROM transcript_events WHERE id = 11`); err != nil {
			t.Fatal(err)
		}
		provider, err := newGooseProvider(st.sqldb)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := provider.DownTo(ctx, LegacyWritableReaderSchemaVersion); err != nil {
			t.Fatalf("DownTo(8): %v", err)
		}
		if downSeq := mustQueryInt64(t, st.sqldb, `SELECT seq FROM sqlite_sequence WHERE name = 'transcript_events'`); downSeq != 11 {
			t.Fatalf("expected DownTo(8) sqlite_sequence.seq=11, got %d", downSeq)
		}
	})

	t.Run("deleted_all_rows_preserves_highwater", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "deleted-all-v8.db")
		now := time.Now().UnixMilli()
		createLegacyTranscriptDB(t, dbPath, func(rawDB *sql.DB) {
			for i := 1; i <= 10; i++ {
				if _, err := rawDB.Exec(`
					INSERT INTO transcript_events (session_uri, seq, role, kind, text_snippet, raw_file, raw_offset, raw_len, created_at)
					VALUES ('lap://codex/delall', ?, 'user', 'message', 'ephemeral', '/tmp/d.jsonl', ?, 9, ?)
				`, i, i*10, now+int64(i)); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := rawDB.Exec(`DELETE FROM transcript_events`); err != nil {
				t.Fatal(err)
			}
		})

		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("Open deleted-all v8->v9: %v", err)
		}
		defer st.Close()
		ev := &TranscriptEvent{
			SessionURI: "lap://codex/delall", Seq: 11, Role: "user", Kind: "message",
			TextSnippet: "after_delete_all", RawFile: "/tmp/d.jsonl", RawOffset: 110, RawLen: 16, CreatedAt: now + 11,
		}
		if err := st.InsertTranscriptEvent(ctx, ev); err != nil || ev.ID != 11 {
			t.Fatalf("expected next ID=11 after migrating deleted-all table with seq=10, got %d err=%v", ev.ID, err)
		}
	})

	t.Run("non_positive_ids_and_direct_cold_compression_and_nulls", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "direct-compress-v8.db")
		now := time.Now().UnixMilli()
		createLegacyTranscriptDB(t, dbPath, func(rawDB *sql.DB) {
			tx, err := rawDB.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(`
				INSERT INTO transcript_events (id, session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
				VALUES
					(-5, 'lap://codex/nonpos', NULL, 1, 'tool', 'tool_result', NULL, NULL, ?, '/tmp/np.jsonl', 0, 900, ?),
					(0,  'lap://codex/nonpos', '',   2, 'tool', 'tool_result', '',   '',   ?, '/tmp/np.jsonl', 900, 900, ?)
			`, makeCompressibleSnippet("negative_id_token_xyz", 18), now-6000, makeCompressibleSnippet("zero_id_token_xyz", 18), now-5999); err != nil {
				t.Fatal(err)
			}
			stmt, err := tx.Prepare(`
				INSERT INTO transcript_events (id, session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
				VALUES (?, 'lap://codex/bulk', NULL, ?, 'tool', 'tool_result', 'exec', '', ?, '/tmp/bulk.jsonl', ?, 900, ?)
			`)
			if err != nil {
				t.Fatal(err)
			}
			for i := 1; i <= 5040; i++ {
				var txt any
				switch {
				case i == 10:
					txt = nil
				case i == 11:
					txt = ""
				case i <= 40 || i == 5040:
					txt = makeCompressibleSnippet(fmt.Sprintf("bulk_row_%04d", i), 18)
				default:
					txt = fmt.Sprintf("short hot row %d", i)
				}
				if _, err := stmt.Exec(i, i, txt, int64(i*1000), now-5040+int64(i)); err != nil {
					t.Fatal(err)
				}
			}
			_ = stmt.Close()
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		})

		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("Open direct-compress v8->v9: %v", err)
		}
		defer st.Close()

		// Cold rows: -5, 0, 1..40 excluding NULL (10) and "" (11) = 40 compressed rows directly on migration.
		if n := mustQueryInt64(t, st.sqldb, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = ?`, SnippetCodecZstd); n != 40 {
			t.Fatalf("expected 40 cold rows compressed directly during v9 migration, got %d", n)
		}
		if n := mustQueryInt64(t, st.sqldb, `SELECT COUNT(*) FROM transcript_events WHERE id >= 41 AND snippet_codec != 0`); n != 0 {
			t.Fatalf("expected 0 hot rows compressed during migration, got %d", n)
		}
		var r10, r11 sql.NullString
		if err := st.sqldb.QueryRowContext(ctx, `SELECT text_snippet FROM transcript_events WHERE id = 10`).Scan(&r10); err != nil || r10.Valid {
			t.Fatalf("expected row 10 text_snippet SQL NULL, got valid=%v val=%q err=%v", r10.Valid, r10.String, err)
		}
		if err := st.sqldb.QueryRowContext(ctx, `SELECT text_snippet FROM transcript_events WHERE id = 11`).Scan(&r11); err != nil || !r11.Valid || r11.String != "" {
			t.Fatalf("expected row 11 text_snippet empty string, got valid=%v val=%q err=%v", r11.Valid, r11.String, err)
		}

		assertSearchableTokens(t, st, "negative_id_token_xyz", "zero_id_token_xyz", "bulk_row_0001", "bulk_row_5040")
		if vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{SampleLimit: 200}); err != nil || !vRep.OK || vRep.TotalEvents != 5042 || vRep.TotalFTSDocs != 5042 {
			t.Fatalf("FTS verify with non-positive IDs failed: %+v err=%v", vRep, err)
		}
		if rbRep, err := st.RebuildTranscriptFTS(ctx); err != nil || rbRep.RowsIndexed != 5042 {
			t.Fatalf("FTS rebuild with non-positive IDs failed: %+v err=%v", rbRep, err)
		}
		if vRep2, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{SampleLimit: 200}); err != nil || !vRep2.OK || vRep2.TotalFTSDocs != 5042 {
			t.Fatalf("post-rebuild FTS verify failed: %+v err=%v", vRep2, err)
		}
		if decCount, err := st.DecompressAllTranscriptSnippets(ctx, 15); err != nil || decCount != 40 {
			t.Fatalf("DecompressAllTranscriptSnippets with non-positive IDs: count=%d err=%v", decCount, err)
		}
	})

	t.Run("non_positive_ids_full_unsampled_verify_and_roundtrip", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "nonpos-full-v8.db")
		now := time.Now().UnixMilli()
		createLegacyTranscriptDB(t, dbPath, func(rawDB *sql.DB) {
			if _, err := rawDB.Exec(`
				INSERT INTO transcript_events (id, session_uri, seq, role, kind, text_snippet, raw_file, raw_offset, raw_len, created_at)
				VALUES
					(-5, 'lap://codex/npfull', 1, 'tool', 'tool_result', ?, '/tmp/npf.jsonl', 0, 700, ?),
					(0,  'lap://codex/npfull', 2, 'tool', 'tool_result', ?, '/tmp/npf.jsonl', 700, 700, ?),
					(1,  'lap://codex/npfull', 3, 'tool', 'tool_result', ?, '/tmp/npf.jsonl', 1400, 700, ?)
			`, makeCompressibleSnippet("unsampled_neg_id_tok", 14), now-30,
				makeCompressibleSnippet("unsampled_zero_id_tok", 14), now-20,
				makeCompressibleSnippet("unsampled_pos_id_tok", 14), now-10); err != nil {
				t.Fatal(err)
			}
		})

		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		if vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{}); err != nil || !vRep.OK || vRep.TotalEvents != 3 || vRep.CheckedRows != 3 {
			t.Fatalf("unsampled FTS verify failed on non-positive IDs: %+v err=%v", vRep, err)
		}
		if rbRep, err := st.RebuildTranscriptFTS(ctx); err != nil || rbRep.RowsIndexed != 3 {
			t.Fatalf("FTS rebuild failed on non-positive IDs: %+v err=%v", rbRep, err)
		}
		if vRep2, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{}); err != nil || !vRep2.OK || vRep2.CheckedRows != 3 {
			t.Fatalf("post-rebuild unsampled FTS verify failed: %+v err=%v", vRep2, err)
		}
		assertSearchableTokens(t, st, "unsampled_neg_id_tok", "unsampled_zero_id_tok", "unsampled_pos_id_tok")
	})
}

func TestMaybeAutoCompactTranscripts_DrainCooldownDisableAndLockSafety(t *testing.T) {
	ctx := context.Background()
	dbPath, st := openNamedTestStore(t, "auto-compact.db")

	// 1. Small DB (<= HotWindowEvents): zero writes, must not stall even under external write lock.
	insertCompressibleBatch(t, st, "lap://codex/auto-small", "/tmp/auto-small.jsonl", "small", 1, 10, 14, 1000)
	release1 := holdExternalWriteLock(t, dbPath, "lock_probe_small")
	t0 := time.Now()
	repSmall, ranSmall, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget: 150 * time.Millisecond, Cooldown: 15 * time.Minute, HotWindowEvents: 5000,
	})
	release1()
	if err != nil || ranSmall || repSmall != nil || time.Since(t0) > 500*time.Millisecond {
		t.Fatalf("expected fast zero-write skip on small DB, got ran=%v rep=%+v err=%v elapsed=%v", ranSmall, repSmall, err, time.Since(t0))
	}

	// 2. Add cold rows beyond HotWindowEvents=5; test kill switch, mid-drain cooldown bypass, and cooldown O(1) skip.
	insertCompressibleBatch(t, st, "lap://codex/auto-drain", "/tmp/auto-drain.jsonl", "auto_row", 11, 25, 16, 2000)

	t.Setenv(autoCompactDisableEnvKey, "1")
	if repOff, ranOff, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget: 2 * time.Second, Cooldown: 15 * time.Minute, HotWindowEvents: 5,
	}); err != nil || ranOff || repOff != nil {
		t.Fatalf("expected kill switch to skip auto-compact, got ran=%v rep=%+v err=%v", ranOff, repOff, err)
	}
	t.Setenv(autoCompactDisableEnvKey, "")

	fakeNow := time.Unix(1_700_000_000, 0)
	nowFn := func() time.Time { return fakeNow }
	if err := writeCompactCursor(ctx, st.sqldb, 5); err != nil {
		t.Fatal(err)
	}
	if err := writeAutoCompactLastCompletedMsBounded(ctx, st.sqldb, fakeNow.UnixMilli(), time.Second); err != nil {
		t.Fatal(err)
	}
	if repMid, ranMid, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget: 2 * time.Second, Cooldown: 15 * time.Minute, HotWindowEvents: 5, BatchSize: 10, Now: nowFn,
	}); err != nil || !ranMid || repMid == nil || repMid.RowsCompressed == 0 {
		t.Fatalf("expected non-zero cursor to bypass cooldown and compress cold rows, got ran=%v rep=%+v err=%v", ranMid, repMid, err)
	}

	fakeNow = fakeNow.Add(20 * time.Minute)
	if repFull, ranFull, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget: 2 * time.Second, Cooldown: 15 * time.Minute, HotWindowEvents: 5, BatchSize: 10, Now: nowFn,
	}); err != nil || !ranFull || repFull == nil || repFull.HasMore {
		t.Fatalf("expected full sweep after cooldown expiry, got ran=%v rep=%+v err=%v", ranFull, repFull, err)
	}

	compCount := mustQueryInt64(t, st.sqldb, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 1`)
	plainCount := mustQueryInt64(t, st.sqldb, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 0`)
	if compCount != 30 || plainCount != 5 {
		t.Fatalf("expected 30 compressed + 5 hot plaintext rows, got compressed=%d plain=%d", compCount, plainCount)
	}

	// Inside cooldown: O(1) zero-write skip even under external write lock.
	fakeNow = fakeNow.Add(5 * time.Minute)
	release2 := holdExternalWriteLock(t, dbPath, "lock_probe_cool")
	repCool, ranCool, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget: 150 * time.Millisecond, Cooldown: 15 * time.Minute, HotWindowEvents: 5, Now: nowFn,
	})
	release2()
	if err != nil || ranCool || repCool != nil {
		t.Fatalf("expected O(1) skip during cooldown, got ran=%v rep=%+v err=%v", ranCool, repCool, err)
	}

	// Cooldown=0 bypasses cooldown (explicit maintenance passes).
	if repMaint, ranMaint, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget: time.Second, Cooldown: 0, HotWindowEvents: 5, Now: nowFn,
	}); err != nil || !ranMaint || repMaint == nil {
		t.Fatalf("expected Cooldown=0 to run immediately, got ran=%v rep=%+v err=%v", ranMaint, repMaint, err)
	}
	if vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{}); err != nil || !vRep.OK {
		t.Fatalf("FTS verify failed after auto-compact: %+v err=%v", vRep, err)
	}
}

func TestDowngradeLegacyTranscriptSchema_RoundtripAndPreflight(t *testing.T) {
	ctx := context.Background()
	dbPath, st := openNamedTestStore(t, "downgrade-roundtrip.db")

	evs := insertCompressibleBatch(t, st, "lap://codex/downgrade-s1", "/tmp/downgrade.jsonl", "downgrade_tok", 1, 15, 16, 3000)
	if cRep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 5, Level: CompressionLevelFast}); err != nil || cRep.RowsCompressed != 10 {
		t.Fatalf("expected 10 compressed rows before downgrade, got %+v err=%v", cRep, err)
	}

	// Disk space preflight rejection accounts for expanded plaintext/refs/WAL and leaves v9 untouched.
	if err := writeCompactCursor(ctx, st.sqldb, 777); err != nil {
		t.Fatal(err)
	}
	compressedOnlyReq := requiredTranscriptCompressionFreeBytes(fileSizeOrZero(dbPath) + fileSizeOrZero(dbPath+"-wal"))
	expandedReq, err := requiredTranscriptDowngradeFreeBytes(ctx, st.sqldb, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if expandedReq <= compressedOnlyReq {
		t.Fatalf("expected expanded downgrade preflight (%d) > compressed-only estimate (%d)", expandedReq, compressedOnlyReq)
	}
	origAvail := availableDiskBytesFn
	availableDiskBytesFn = func(string) (uint64, error) { return uint64(expandedReq - 1), nil }
	_, lowErr := st.DowngradeLegacyTranscriptSchema(ctx)
	availableDiskBytesFn = origAvail
	if !errors.Is(lowErr, ErrInsufficientDiskSpace) || !st.NormalizedTranscriptSchema() {
		t.Fatalf("expected ErrInsufficientDiskSpace leaving v9 intact, got %v", lowErr)
	}
	if n := mustQueryInt64(t, st.sqldb, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 1`); n != 10 {
		t.Fatalf("expected all 10 compressed rows untouched after preflight rejection, got %d", n)
	}
	if cur, err := readCompactCursor(ctx, st.sqldb); err != nil || cur != 777 {
		t.Fatalf("expected compact cursor 777 untouched after preflight rejection, got %d err=%v", cur, err)
	}

	// Real single-tx downgrade: decodes all 10 compressed rows on the fly and downgrades to v8.
	dRep, err := st.DowngradeLegacyTranscriptSchema(ctx)
	if err != nil || dRep.DecompressedRows != 10 || dRep.SchemaVersion != LegacyWritableReaderSchemaVersion || st.NormalizedTranscriptSchema() {
		t.Fatalf("unexpected downgrade result: rep=%+v normalized=%v err=%v", dRep, st.NormalizedTranscriptSchema(), err)
	}
	if _, err := st.DowngradeLegacyTranscriptSchema(ctx); err == nil {
		t.Fatalf("expected second downgrade on legacy schema to return error")
	}
	if ver := mustQuerySchemaVersion(t, st.sqldb); ver != LegacyWritableReaderSchemaVersion {
		t.Fatalf("expected goose version %d, got %d", LegacyWritableReaderSchemaVersion, ver)
	}
	for _, ev := range evs {
		var got string
		if err := st.sqldb.QueryRowContext(ctx, `SELECT text_snippet FROM transcript_events WHERE session_uri = 'lap://codex/downgrade-s1' AND seq = ?`, ev.Seq).Scan(&got); err != nil {
			t.Fatalf("read legacy row seq=%d: %v", ev.Seq, err)
		}
		if got != ev.TextSnippet {
			t.Fatalf("row seq=%d snippet mismatch after downgrade", ev.Seq)
		}
	}
	assertSearchableTokens(t, st, "downgrade_tok_0001")
}

func TestDowngradeLegacyTranscriptSchema_RejectsDanglingRefsAndSerializesOnMigrateLock(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name      string
		deleteSQL string
		wantErr   string
	}{
		{"dangling_session_ref", `DELETE FROM transcript_session_refs WHERE session_uri = 'lap://codex/dangle-s2'`, "missing transcript_session_refs"},
		{"dangling_path_ref", `DELETE FROM transcript_path_refs WHERE raw_file = '/tmp/dangle-2.jsonl'`, "missing transcript_path_refs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, st := openNamedTestStore(t, tc.name+".db")
			for i, uri := range []string{"lap://codex/dangle-s1", "lap://codex/dangle-s2"} {
				if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
					SessionURI: uri, Seq: 1, Role: "user", Kind: "message",
					TextSnippet: fmt.Sprintf("dangling_ref_token_%d", i+1),
					RawFile:     fmt.Sprintf("/tmp/dangle-%d.jsonl", i+1), RawOffset: 0, RawLen: 50, CreatedAt: int64(1000 + i),
				}); err != nil {
					t.Fatal(err)
				}
			}
			for _, q := range []string{`PRAGMA foreign_keys = OFF`, tc.deleteSQL, `PRAGMA foreign_keys = ON`} {
				if _, err := st.sqldb.ExecContext(ctx, q); err != nil {
					t.Fatal(err)
				}
			}

			if _, downErr := st.DowngradeLegacyTranscriptSchema(ctx); downErr == nil || !strings.Contains(downErr.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, downErr)
			}
			if !st.NormalizedTranscriptSchema() {
				t.Fatalf("expected schema to remain normalized after failed downgrade")
			}
			if cnt := mustQueryInt64(t, st.sqldb, `SELECT COUNT(*) FROM transcript_events`); cnt != 2 {
				t.Fatalf("expected both original rows preserved after rollback, got %d", cnt)
			}
			if ver := mustQuerySchemaVersion(t, st.sqldb); ver != CurrentReaderSchemaVersion {
				t.Fatalf("expected schema version %d preserved, got %d", CurrentReaderSchemaVersion, ver)
			}
		})
	}

	t.Run("migration_lock_serialization", func(t *testing.T) {
		dbPath, st := openNamedTestStore(t, "downgrade-lock.db")
		if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
			SessionURI: "lap://codex/lock-s1", Seq: 1, Role: "user", Kind: "message",
			TextSnippet: "lock serialization test", RawFile: "/tmp/l.jsonl", RawOffset: 0, RawLen: 20, CreatedAt: 1000,
		}); err != nil {
			t.Fatal(err)
		}

		locked, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- withMigrationLock(ctx, dbPath, func() error {
				close(locked)
				<-release
				return nil
			})
		}()
		<-locked

		shortCtx, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
		defer cancel()
		if _, err := st.DowngradeLegacyTranscriptSchema(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
			close(release)
			t.Fatalf("expected downgrade to wait on migration lock until deadline, got %v", err)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if rep, err := st.DowngradeLegacyTranscriptSchema(ctx); err != nil || rep.SchemaVersion != LegacyWritableReaderSchemaVersion {
			t.Fatalf("expected downgrade to succeed once migration lock released, got rep=%+v err=%v", rep, err)
		}
	})
}

func TestDowngradeLegacyTranscriptSchema_AtomicRollbackOnDecodeErrorAndMidBatchFailure(t *testing.T) {
	ctx := context.Background()

	t.Run("corrupt_zstd_blob_preserves_compressed_rows_and_cursor", func(t *testing.T) {
		_, st := openNamedTestStore(t, "down-corrupt-zstd.db")
		insertCompressibleBatch(t, st, "lap://codex/corrupt-down", "/tmp/corrupt-down.jsonl", "corrupt_down_tok", 1, 15, 16, 1000)
		if cRep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 5, Level: CompressionLevelFast}); err != nil || cRep.RowsCompressed != 10 {
			t.Fatalf("expected 10 compressed rows, got %+v err=%v", cRep, err)
		}
		if err := writeCompactCursor(ctx, st.sqldb, 8000); err != nil {
			t.Fatal(err)
		}
		if _, err := st.sqldb.ExecContext(ctx, `UPDATE transcript_events SET snippet_blob = X'deadbeef010203' WHERE id = 5`); err != nil {
			t.Fatal(err)
		}

		if _, err := st.DowngradeLegacyTranscriptSchema(ctx); err == nil || !strings.Contains(err.Error(), "decode") {
			t.Fatalf("expected decode error on corrupt Zstd blob, got %v", err)
		}
		if !st.NormalizedTranscriptSchema() {
			t.Fatalf("expected schema to remain normalized after corrupt-blob downgrade failure")
		}
		total := mustQueryInt64(t, st.sqldb, `SELECT COUNT(*) FROM transcript_events`)
		comp := mustQueryInt64(t, st.sqldb, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 1`)
		if total != 15 || comp != 10 {
			t.Fatalf("expected 15 total and 10 compressed rows preserved after rollback, got total=%d comp=%d", total, comp)
		}
		if cur, err := readCompactCursor(ctx, st.sqldb); err != nil || cur != 8000 {
			t.Fatalf("expected compact cursor 8000 preserved after rollback, got %d err=%v", cur, err)
		}
	})

	t.Run("mid_batch_failure_after_2000_rows_rolls_back_atomically", func(t *testing.T) {
		_, st := openNamedTestStore(t, "down-midbatch.db")
		const totalRows = 2400
		payload := makeCompressibleSnippet("midbatch_down_tok", 14)
		events := make([]*TranscriptEvent, 0, totalRows)
		for i := 1; i <= totalRows; i++ {
			events = append(events, &TranscriptEvent{
				SessionURI: "lap://codex/midbatch-down", Seq: i, Role: "tool", Kind: "tool_result",
				TextSnippet: fmt.Sprintf("%s_%04d", payload, i), RawFile: "/tmp/midbatch-down.jsonl",
				RawOffset: int64(i * 750), RawLen: 750, CreatedAt: int64(2000 + i),
			})
		}
		if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
			t.Fatal(err)
		}
		if cRep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 400, Level: CompressionLevelFast}); err != nil || cRep.RowsCompressed != 2000 {
			t.Fatalf("expected 2000 compressed rows, got %+v err=%v", cRep, err)
		}
		if err := writeCompactCursor(ctx, st.sqldb, 1234); err != nil {
			t.Fatal(err)
		}

		origHook := transcriptCompressionDownAfterBatchHook
		transcriptCompressionDownAfterBatchHook = func(moved int) error {
			if moved >= transcriptCompressionMoveBatchSize {
				return errors.New("injected mid-downgrade batch failure")
			}
			return nil
		}
		_, failErr := st.DowngradeLegacyTranscriptSchema(ctx)
		transcriptCompressionDownAfterBatchHook = origHook
		if failErr == nil || !strings.Contains(failErr.Error(), "injected mid-downgrade batch failure") {
			t.Fatalf("expected injected mid-batch failure, got %v", failErr)
		}

		total := mustQueryInt64(t, st.sqldb, `SELECT COUNT(*) FROM transcript_events`)
		comp := mustQueryInt64(t, st.sqldb, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 1`)
		if total != totalRows || comp != 2000 {
			t.Fatalf("mid-batch rollback lost rows/compression: total=%d comp=%d", total, comp)
		}
		if cur, err := readCompactCursor(ctx, st.sqldb); err != nil || cur != 1234 {
			t.Fatalf("mid-batch rollback modified cursor: got %d err=%v", cur, err)
		}
		if vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{SampleLimit: 200}); err != nil || !vRep.OK {
			t.Fatalf("v9 FTS damaged after mid-batch downgrade rollback: %+v err=%v", vRep, err)
		}

		if dRep, err := st.DowngradeLegacyTranscriptSchema(ctx); err != nil || dRep.DecompressedRows != 2000 || dRep.SchemaVersion != LegacyWritableReaderSchemaVersion {
			t.Fatalf("clean multi-batch single-tx downgrade failed: rep=%+v err=%v", dRep, err)
		}
		if v8Total := mustQueryInt64(t, st.sqldb, `SELECT COUNT(*) FROM transcript_events`); v8Total != totalRows {
			t.Fatalf("expected %d rows after v8 downgrade, got %d", totalRows, v8Total)
		}
		if hits, err := st.SearchTranscripts(ctx, "midbatch_down_tok", 5); err != nil || len(hits) == 0 {
			t.Fatalf("expected legacy v8 FTS hits after multi-batch downgrade, got %+v err=%v", hits, err)
		}
	})
}

func TestMaybeAutoCompactTranscripts_ExactHotWindowWithFreelistZeroWrites(t *testing.T) {
	ctx := context.Background()
	dbPath, st := openNamedTestStore(t, "exact-5k-freelist.db")

	// Insert 5,040 rows and delete 40 rows -> EXACTLY 5,000 rows WITH freelist pages > 0.
	payload := makeCompressibleSnippet("exact5k", 14)
	events := make([]*TranscriptEvent, 0, 5040)
	for i := 1; i <= 5040; i++ {
		events = append(events, &TranscriptEvent{
			SessionURI: "lap://codex/exact5k", Seq: i, Role: "tool", Kind: "tool_result",
			TextSnippet: payload, RawFile: "/tmp/exact5k.jsonl", RawOffset: int64(i * 700), RawLen: 700, CreatedAt: int64(1000 + i),
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
		t.Fatal(err)
	}
	if _, err := st.sqldb.ExecContext(ctx, `DELETE FROM transcript_events WHERE id <= 40`); err != nil {
		t.Fatal(err)
	}
	rowCount := mustQueryInt64(t, st.sqldb, `SELECT COUNT(*) FROM transcript_events`)
	freeBefore := mustQueryInt64(t, st.sqldb, `PRAGMA freelist_count`)
	if rowCount != 5000 || freeBefore == 0 {
		t.Fatalf("precondition failed: expected 5000 rows with freelist > 0, got rows=%d free=%d", rowCount, freeBefore)
	}

	release := holdExternalWriteLock(t, dbPath, "exact5k_lock")
	t0 := time.Now()
	repAuto, ranAuto, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget: 150 * time.Millisecond, Cooldown: 15 * time.Minute, HotWindowEvents: 5000,
	})
	if err != nil || ranAuto || repAuto != nil || time.Since(t0) > 400*time.Millisecond {
		release()
		t.Fatalf("exact 5000 rows auto-compact must skip with zero writes, got ran=%v rep=%+v err=%v elapsed=%v", ranAuto, repAuto, err, time.Since(t0))
	}
	t1 := time.Now()
	repComp, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents: 5000, Budget: 150 * time.Millisecond, Resume: true, IncrementalVacuum: true,
	})
	release()
	if err != nil || repComp.HotCutoffID != 0 || repComp.IncrementalVacuumed || repComp.LockBusyStopped || time.Since(t1) > 400*time.Millisecond {
		t.Fatalf("exact 5000 rows budgeted compact must do zero writes/vacuum, got %+v err=%v elapsed=%v", repComp, err, time.Since(t1))
	}
	if lastMs, err := readAutoCompactLastCompletedMs(ctx, st.sqldb); err != nil || lastMs != 0 {
		t.Fatalf("expected no cooldown timestamp written at exact 5000 rows, got %d err=%v", lastMs, err)
	}
}

func TestVerifyTranscriptFTSConsistency_UniformSamplingCoversHeadAndTail(t *testing.T) {
	ctx := context.Background()
	_, st := openNamedTestStore(t, "uniform-sample-tail.db")

	const totalRows, sampleLimit = 199, 100
	events := make([]*TranscriptEvent, 0, totalRows)
	for i := 1; i <= totalRows; i++ {
		events = append(events, &TranscriptEvent{
			SessionURI: "lap://codex/sample-tail", Seq: i, Role: "user", Kind: "message",
			TextSnippet: fmt.Sprintf("uniform sample row token_%04d ok", i),
			RawFile:     "/tmp/sample-tail.jsonl", RawOffset: int64(i * 64), RawLen: 64, CreatedAt: int64(1000 + i),
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
		t.Fatal(err)
	}
	if healthyRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{SampleLimit: sampleLimit}); err != nil || !healthyRep.OK || healthyRep.CheckedRows != sampleLimit {
		t.Fatalf("expected healthy 199-row DB sampled(100) to pass with checked=100, got %+v err=%v", healthyRep, err)
	}

	tailID := mustQueryInt64(t, st.sqldb, `SELECT MAX(id) FROM transcript_events`)
	corruptFTSRow(t, st.sqldb, tailID, "uniform sample row corrupted_tail ok")

	tailRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{SampleLimit: sampleLimit})
	if err != nil || tailRep.OK || tailRep.CheckedRows != sampleLimit || tailRep.MismatchedRows != 1 {
		t.Fatalf("expected uniform sampling(100) on 199 rows to catch tail row corruption, got %+v err=%v", tailRep, err)
	}
}

func TestCompactTranscriptSnippets_SparseCandidatesAdvanceCursorAcrossEmptyPages(t *testing.T) {
	ctx := context.Background()
	_, st := openNamedTestStore(t, "sparse-candidates.db")

	events := make([]*TranscriptEvent, 0, 1201)
	for i := 1; i <= 1200; i++ {
		events = append(events, &TranscriptEvent{
			SessionURI: "lap://codex/sparse", Seq: i, Role: "user", Kind: "message",
			TextSnippet: fmt.Sprintf("short row %d", i), RawFile: "/tmp/sparse.jsonl",
			RawOffset: int64(i * 32), RawLen: 32, CreatedAt: int64(1000 + i),
		})
	}
	events = append(events, &TranscriptEvent{
		SessionURI: "lap://codex/sparse", Seq: 1201, Role: "tool", Kind: "tool_result",
		TextSnippet: makeCompressibleSnippet("sparse_tail_needle", 18),
		RawFile:     "/tmp/sparse.jsonl", RawOffset: 50000, RawLen: 900, CreatedAt: 2500,
	})
	if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
		t.Fatal(err)
	}

	var prevAfter int64
	compressedTotal, passes := 0, 0
	for {
		passes++
		if passes > 10 {
			t.Fatalf("sparse compaction failed to converge within 10 passes (prevAfter=%d)", prevAfter)
		}
		rep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
			HotWindowEvents: -1, Level: CompressionLevelFast, MaxRows: 300, BatchSize: 100,
			Budget: 200 * time.Millisecond, Resume: true,
		})
		if err != nil || rep.RowsScanned > 300 {
			t.Fatalf("pass %d invalid: rep=%+v err=%v", passes, rep, err)
		}
		compressedTotal += rep.RowsCompressed
		if !rep.HasMore {
			if rep.NextAfterID != 0 {
				t.Fatalf("expected cursor reset to 0 on completion, got %d", rep.NextAfterID)
			}
			break
		}
		if rep.NextAfterID <= prevAfter {
			t.Fatalf("pass %d did not advance cursor monotonically: prev=%d next=%d", passes, prevAfter, rep.NextAfterID)
		}
		prevAfter = rep.NextAfterID
	}
	if passes != 5 || compressedTotal != 1 {
		t.Fatalf("expected exact 5 bounded passes compressing 1 tail candidate, got passes=%d compressed=%d", passes, compressedTotal)
	}
	if vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{}); err != nil || !vRep.OK {
		t.Fatalf("FTS verify failed after sparse compaction: %+v err=%v", vRep, err)
	}
}
