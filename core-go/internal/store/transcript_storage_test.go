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

func TestFreshDB_AutoVacuumIncremental_AndUpgradedLegacyPreservesUntilEnabled(t *testing.T) {
	ctx := context.Background()

	// 1. Fresh DB via store.Open starts with auto_vacuum = INCREMENTAL (2).
	freshOpenPath := filepath.Join(t.TempDir(), "fresh-open", "state.db")
	st1, err := Open(ctx, freshOpenPath)
	if err != nil {
		t.Fatalf("Open fresh: %v", err)
	}
	name, mode, err := readAutoVacuumMode(ctx, st1.sqldb)
	if err != nil || mode != 2 {
		t.Fatalf("expected fresh Open auto_vacuum=incremental(2), got %s(%d) err=%v", name, mode, err)
	}
	_ = st1.Close()

	// 2. Fresh DB via OpenForReader also starts with auto_vacuum = INCREMENTAL (2).
	freshReaderPath := filepath.Join(t.TempDir(), "fresh-reader", "state.db")
	st2, rMode, err := OpenForReader(ctx, freshReaderPath, OpenForReaderOpts{})
	if err != nil || rMode != ReaderDBModeRWIndexed {
		t.Fatalf("OpenForReader fresh: mode=%s err=%v", rMode, err)
	}
	name, mode, err = readAutoVacuumMode(ctx, st2.sqldb)
	if err != nil || mode != 2 {
		t.Fatalf("expected fresh OpenForReader auto_vacuum=incremental(2), got %s(%d) err=%v", name, mode, err)
	}
	_ = st2.Close()

	// 3. Legacy v8 DB created without auto_vacuum stays auto_vacuum=none(0) across migration,
	// and switches to incremental(2) when EnableIncrementalVacuum=true runs.
	legacyDir := filepath.Join(t.TempDir(), "legacy-v8")
	if err := os.MkdirAll(legacyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	legacyPath := filepath.Join(legacyDir, "state.db")
	rawDB, err := sql.Open("sqlite", legacyPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`PRAGMA auto_vacuum=NONE`); err != nil {
		t.Fatal(err)
	}
	if err := applyMigrationsUpToNoLock(ctx, rawDB, legacyPath, 8); err != nil {
		t.Fatalf("migrate to v8: %v", err)
	}
	_ = rawDB.Close()

	upgraded, err := Open(ctx, legacyPath)
	if err != nil {
		t.Fatalf("upgrade v8->v9: %v", err)
	}
	defer upgraded.Close()
	name, mode, err = readAutoVacuumMode(ctx, upgraded.sqldb)
	if err != nil || mode != 0 {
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
	v8Dir := filepath.Join(t.TempDir(), "v8-to-v9")
	if err := os.MkdirAll(v8Dir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(v8Dir, "state.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, 8); err != nil {
		t.Fatalf("apply v8: %v", err)
	}
	now := time.Now().UnixMilli()
	if _, err := rawDB.Exec(`
		INSERT INTO sessions (session_uri, driver, ownership, status, capabilities_json, updated_at)
		VALUES ('lap://antigravity/multi-path', 'antigravity', 'observed', 'idle', '{}', ?)
	`, now); err != nil {
		t.Fatal(err)
	}
	body1 := makeCompressibleSnippet("multipath_alpha_token", 20)
	body2 := makeCompressibleSnippet("multipath_beta_token", 20)
	if _, err := rawDB.Exec(`
		INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
		VALUES
			('lap://antigravity/multi-path', 't1', 1, 'user', 'message', '', '["a.go"]', ?, '/tmp/file1.jsonl', 0, 100, ?),
			('lap://antigravity/multi-path', 't2', 2, 'assistant', 'message', '', '["b.go"]', ?, '/tmp/file2.jsonl', 100, 120, ?)
	`, body1, now-1000, body2, now); err != nil {
		t.Fatal(err)
	}
	_ = rawDB.Close()

	// Upgrade v8 -> v9 via store.Open.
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

	// Compress all rows.
	compRep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: -1})
	if err != nil || compRep.RowsCompressed != 2 {
		t.Fatalf("expected 2 compressed rows, got rep=%+v err=%v", compRep, err)
	}

	// Single-transaction Goose Down to v8 decodes compressed rows directly in one atomic tx
	// and preserves full text, multi-path mapping, and legacy FTS without calling --decompress-all first!
	provider, err := newGooseProvider(st.sqldb)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.DownTo(ctx, 8); err != nil {
		t.Fatalf("expected atomic single-tx Goose DownTo(8) to decode compressed rows and succeed: %v", err)
	}
	_ = st.Close()

	// Re-open downgraded v8 DB read-only via OpenForReader and verify full text + FTS search!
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
	dbPath := filepath.Join(t.TempDir(), "resumable.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Now().UnixMilli()
	_ = st.UpsertSession(ctx, &Session{
		SessionURI: "lap://codex/resume-s1",
		Driver:     "codex",
		Ownership:  "observed",
		Status:     "idle",
		UpdatedAt:  now,
	})

	// Rows 1 & 2: 180 CJK characters each (540 UTF-8 bytes >= 512 MinBytes, but < 200 MinChars -> skipped!).
	cjk180 := strings.Repeat("测", 180)
	if len(cjk180) != 540 {
		t.Fatalf("expected 540 bytes, got %d", len(cjk180))
	}
	var evs []*TranscriptEvent
	evs = append(evs,
		&TranscriptEvent{SessionURI: "lap://codex/resume-s1", Seq: 1, Role: "user", Kind: "message", TextSnippet: cjk180, RawFile: "/tmp/r.jsonl", RawOffset: 0, RawLen: 540, CreatedAt: now - 100},
		&TranscriptEvent{SessionURI: "lap://codex/resume-s1", Seq: 2, Role: "assistant", Kind: "message", TextSnippet: cjk180, RawFile: "/tmp/r.jsonl", RawOffset: 540, RawLen: 540, CreatedAt: now - 90},
	)
	// Rows 3..6: 4 compressible cold rows.
	for i := 3; i <= 6; i++ {
		evs = append(evs, &TranscriptEvent{
			SessionURI:  "lap://codex/resume-s1",
			Seq:         i,
			Role:        "tool",
			Kind:        "tool_result",
			TextSnippet: makeCompressibleSnippet(fmt.Sprintf("cold_row_%d", i), 20),
			RawFile:     "/tmp/r.jsonl",
			RawOffset:   int64(i * 1000),
			RawLen:      900,
			CreatedAt:   now - int64(80-i),
		})
	}
	// Rows 7..8: hot window rows (HotWindowEvents=2).
	for i := 7; i <= 8; i++ {
		evs = append(evs, &TranscriptEvent{
			SessionURI:  "lap://codex/resume-s1",
			Seq:         i,
			Role:        "assistant",
			Kind:        "message",
			TextSnippet: makeCompressibleSnippet(fmt.Sprintf("hot_row_%d", i), 20),
			RawFile:     "/tmp/r.jsonl",
			RawOffset:   int64(i * 1000),
			RawLen:      900,
			CreatedAt:   now + int64(i),
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}

	// Pass 1 (MaxRows=2, Resume=true): scans the 2 skipped CJK rows and MUST advance cursor past them!
	r1, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents:   2,
		MaxRows:           2,
		BatchSize:         2,
		Resume:            true,
		IncrementalVacuum: false,
	})
	if err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if r1.RowsScanned != 2 || r1.RowsSkipped != 2 || r1.RowsCompressed != 0 || !r1.HasMore || r1.NextAfterID != evs[1].ID {
		t.Fatalf("unexpected pass 1 report: %+v", r1)
	}

	// Pass 2 (MaxRows=2, Resume=true): resumes after evs[1].ID and compresses rows 3 & 4!
	r2, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents:   2,
		MaxRows:           2,
		BatchSize:         2,
		Resume:            true,
		IncrementalVacuum: false,
	})
	if err != nil {
		t.Fatalf("pass 2: %v", err)
	}
	if r2.StartAfterID != evs[1].ID || r2.RowsCompressed != 2 || !r2.HasMore || r2.NextAfterID != evs[3].ID {
		t.Fatalf("unexpected pass 2 report: %+v", r2)
	}

	// Pass 3 (MaxRows=2, Resume=true): compresses rows 5 & 6, completes sweep, and resets cursor to 0!
	r3, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents:   2,
		MaxRows:           2,
		BatchSize:         2,
		Resume:            true,
		IncrementalVacuum: true,
	})
	if err != nil {
		t.Fatalf("pass 3: %v", err)
	}
	if r3.StartAfterID != evs[3].ID || r3.RowsCompressed != 2 || r3.HasMore || r3.NextAfterID != 0 {
		t.Fatalf("unexpected pass 3 report: %+v", r3)
	}
	savedCursor, err := readCompactCursor(ctx, st.sqldb)
	if err != nil || savedCursor != 0 {
		t.Fatalf("expected persisted compact cursor reset to 0, got %d err=%v", savedCursor, err)
	}

	// Verify hot window rows 7 & 8 stayed plaintext!
	var hotCompressed int
	if err := st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events WHERE id >= ? AND snippet_codec != 0`, evs[6].ID).Scan(&hotCompressed); err != nil {
		t.Fatal(err)
	}
	if hotCompressed != 0 {
		t.Fatalf("hot window rows must remain plaintext, got %d compressed", hotCompressed)
	}
}

func TestCompactTranscriptSnippets_BudgetGuardAndTimeoutResume(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "budget.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// FullVacuum or EnableIncrementalVacuum with finite Budget must be rejected.
	if _, err := st.CompactTranscriptSnippets(ctx, CompactOpts{Budget: 50 * time.Millisecond, FullVacuum: true}); err == nil {
		t.Fatalf("expected error combining Budget>0 with FullVacuum")
	}
	if _, err := st.CompactTranscriptSnippets(ctx, CompactOpts{Budget: 50 * time.Millisecond, EnableIncrementalVacuum: true}); err == nil {
		t.Fatalf("expected error combining Budget>0 with EnableIncrementalVacuum")
	}

	now := time.Now().UnixMilli()
	var evs []*TranscriptEvent
	for i := 1; i <= 20; i++ {
		evs = append(evs, &TranscriptEvent{
			SessionURI:  "lap://codex/budget-s1",
			Seq:         i,
			Role:        "tool",
			Kind:        "tool_result",
			TextSnippet: makeCompressibleSnippet(fmt.Sprintf("budget_item_%d", i), 25),
			RawFile:     "/tmp/b.jsonl",
			RawOffset:   int64(i * 2000),
			RawLen:      1500,
			CreatedAt:   now + int64(i),
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}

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

	// Tiny budget (1ns) exits immediately without running incremental_vacuum or blocking checkpoint.
	t0 := time.Now()
	r1, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents:   -1,
		Budget:            time.Nanosecond,
		Resume:            true,
		IncrementalVacuum: true,
	})
	elapsed := time.Since(t0)
	if err != nil {
		t.Fatalf("budgeted run 1: %v", err)
	}
	if !r1.HasMore || r1.IncrementalVacuumed || r1.Vacuumed {
		t.Fatalf("expected immediate budget stop without vacuum, got %+v", r1)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("budgeted run blocked unexpectedly: %v", elapsed)
	}

	// Follow-up run with generous budget finishes all 20 rows without blocking on roTx!
	r2, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents:   -1,
		Budget:            5 * time.Second,
		BatchSize:         5,
		Resume:            true,
		IncrementalVacuum: true,
	})
	if err != nil {
		t.Fatalf("budgeted run 2: %v", err)
	}
	if r2.RowsCompressed != 20 || r2.HasMore {
		t.Fatalf("expected all 20 rows compressed, got %+v", r2)
	}
}

func TestLiteralFallback_ExactASCIILowerParityAcrossPlainMixedColdAndROCompat(t *testing.T) {
	ctx := context.Background()

	seedSession := func(t *testing.T, insertFn func(ev *TranscriptEvent)) {
		t.Helper()
		now := time.Now().UnixMilli()
		// 1. Unicode case-folding edge case: "xÄbc" must NOT match "äb" (matching SQLite ASCII LOWER),
		// while "xäbc" MUST match "äb" and "XAB_marker" MUST match "ab_marker".
		pad := strings.Repeat("filler token line for zstd compression eligibility\n", 18)
		insertFn(&TranscriptEvent{
			SessionURI: "lap://codex/unicode-s", Seq: 1, Role: "assistant", Kind: "message",
			TextSnippet: "xÄbc " + pad, RawFile: "/tmp/u.jsonl", RawOffset: 0, RawLen: 100, CreatedAt: now - 5000,
		})
		insertFn(&TranscriptEvent{
			SessionURI: "lap://codex/unicode-s", Seq: 2, Role: "assistant", Kind: "message",
			TextSnippet: "xäbc " + pad, RawFile: "/tmp/u.jsonl", RawOffset: 100, RawLen: 100, CreatedAt: now - 4000,
		})

		// 2. Pre-dedup fetchLimit=max(limit*4, 40) boundary:
		// Session B has 1 older match (41st in created_at DESC order),
		// Session A has 40 newer matches (1st..40th in created_at DESC order).
		// With limit=2 and maxPerSession=1, v8 stops at the 40th literal match and returns ONLY Session A.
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

	// Build a real v8 DB opened read-only via OpenForReader (ro_compat).
	v8Path := filepath.Join(t.TempDir(), "v8-parity.db")
	rawV8, err := sql.Open("sqlite", v8Path)
	if err != nil {
		t.Fatal(err)
	}
	if err := applyMigrationsUpToNoLock(ctx, rawV8, v8Path, 8); err != nil {
		t.Fatal(err)
	}
	seedSession(t, func(ev *TranscriptEvent) {
		if _, err := rawV8.Exec(`
			INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
			VALUES (?, '', ?, ?, ?, '', '', ?, ?, ?, ?, ?)
		`, ev.SessionURI, ev.Seq, ev.Role, ev.Kind, ev.TextSnippet, ev.RawFile, ev.RawOffset, ev.RawLen, ev.CreatedAt); err != nil {
			t.Fatal(err)
		}
	})
	_ = rawV8.Close()

	v8Store, mode, err := OpenForReader(ctx, v8Path, OpenForReaderOpts{ReadOnly: true})
	if err != nil || mode != ReaderDBModeROCompat {
		t.Fatalf("open v8 ro_compat: mode=%s err=%v", mode, err)
	}
	defer v8Store.Close()

	// Build a v9 DB and test 3 states: plaintext, mixed (hot=20), all-compressed (hot=-1).
	v9Path := filepath.Join(t.TempDir(), "v9-parity.db")
	v9Store, err := Open(ctx, v9Path)
	if err != nil {
		t.Fatal(err)
	}
	defer v9Store.Close()
	seedSession(t, func(ev *TranscriptEvent) {
		if err := v9Store.InsertTranscriptEvent(ctx, ev); err != nil {
			t.Fatal(err)
		}
	})

	checkParity := func(label string, cand *Store) {
		t.Helper()
		// 1. Unicode case-folding: "äb" must match ONLY seq=2 ("xäbc"), NEVER seq=1 ("xÄbc").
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

		// 2. fetchLimit=40 pre-dedup cutoff: limit=2, MaxHitsPerSession=1 -> MUST return ONLY sess-A (1 hit), matching v8!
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

	if _, err := v9Store.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 20, IncrementalVacuum: false}); err != nil {
		t.Fatal(err)
	}
	checkParity("v9-mixed-hot20", v9Store)

	if _, err := v9Store.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: -1, IncrementalVacuum: false}); err != nil {
		t.Fatal(err)
	}
	checkParity("v9-all-compressed", v9Store)
}

func TestCodexUpgradeCAS_Reattribute_AndDecompressCAS_OnCompressedRows(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "codex-cas.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Now().UnixMilli()
	oldURI := "lap://codex/parent-1"
	childURI := "lap://codex/child-1"
	rollout := "/tmp/rollout-cas.jsonl"
	_ = st.UpsertSession(ctx, &Session{SessionURI: oldURI, Driver: "codex", Ownership: "observed", Status: "idle", UpdatedAt: now})
	_ = st.UpsertSession(ctx, &Session{SessionURI: childURI, Driver: "codex", Ownership: "observed", Status: "idle", UpdatedAt: now})

	oldText := makeCompressibleSnippet("legacy_codex_placeholder_token", 18)
	newText := makeCompressibleSnippet("upgraded_codex_real_output_token", 18)
	ev := &TranscriptEvent{
		SessionURI: oldURI, TurnID: "t1", Seq: 1, Role: "tool", Kind: "tool_result",
		ToolName: "exec", FilesTouched: "", TextSnippet: oldText,
		RawFile: rollout, RawOffset: 0, RawLen: 500, CreatedAt: now,
	}
	src := &TranscriptSource{
		SourceID: "codex:jsonl:" + rollout, Driver: "codex", SessionURI: oldURI,
		SourceKind: "jsonl", Locator: rollout, CursorToken: "500", MtimeMs: now,
	}
	if _, err := st.CommitTranscriptDelta(ctx, nil, src, []*TranscriptEvent{ev}); err != nil {
		t.Fatal(err)
	}

	// Compress the cold row before Codex in-place upgrade runs.
	rep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: -1})
	if err != nil || rep.RowsCompressed != 1 {
		t.Fatalf("expected 1 compressed row, got %+v err=%v", rep, err)
	}

	// 1. Wrong OldTextSnippet must fail with ErrCodexUpgradeConflict.
	_, err = st.CommitCodexInPlaceUpgradeBatch(ctx, CodexUpgradeCommitReq{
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

	// 2. Matching decoded OldTextSnippet succeeds on compressed row and updates FTS atomically!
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
	vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{})
	if err != nil || !vRep.OK {
		t.Fatalf("post-reattribute FTS verify failed: %+v err=%v", vRep, err)
	}

	// 4. DecompressAllTranscriptSnippets uses old-blob CAS: if another writer updates snippet_blob
	// concurrently, stale decoded plaintext is NEVER written back.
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
	// Simulate concurrent writer mutating blob right before Decompress executes its UPDATE:
	// First verify raw CAS SQL with stale curBlob affects 0 rows when blob changed!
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
	// Now DecompressAllTranscriptSnippets decodes the newerBlob cleanly.
	n, err := st.DecompressAllTranscriptSnippets(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("DecompressAllTranscriptSnippets: n=%d err=%v", n, err)
	}
	evsAfter, err := st.ListTranscriptEvents(ctx, childURI)
	if err != nil || len(evsAfter) != 1 || evsAfter[0].TextSnippet != newerText {
		t.Fatalf("expected newerText preserved after decompress, got %+v err=%v", evsAfter, err)
	}
}

func TestInspectSummary_LazyDecodeMatchesPlaintext(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "summary-lazy.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Now().UnixMilli()
	uri := "lap://antigravity/lazy-sum"
	_ = st.UpsertSession(ctx, &Session{SessionURI: uri, Driver: "antigravity", Ownership: "observed", Status: "idle", UpdatedAt: now})

	firstUser := "FIRST_USER_SUMMARY_PROMPT " + makeCompressibleSnippet("u1", 16)
	midTool := makeCompressibleSnippet("mid_tool_payload", 20)
	lastAsst := "LAST_ASSISTANT_SUMMARY_REPLY " + makeCompressibleSnippet("a_last", 16)

	evs := []*TranscriptEvent{
		{SessionURI: uri, Seq: 1, Role: "user", Kind: "message", TextSnippet: firstUser, FilesTouched: `["main.go"]`, RawFile: "/tmp/s.jsonl", RawOffset: 0, RawLen: 100, CreatedAt: now - 300},
		{SessionURI: uri, Seq: 2, Role: "assistant", Kind: "tool_call", ToolName: "run_command", TextSnippet: midTool, FilesTouched: `["store.go"]`, RawFile: "/tmp/s.jsonl", RawOffset: 100, RawLen: 100, CreatedAt: now - 200},
		{SessionURI: uri, Seq: 3, Role: "tool", Kind: "error", TextSnippet: midTool, RawFile: "/tmp/s.jsonl", RawOffset: 200, RawLen: 100, CreatedAt: now - 100},
		{SessionURI: uri, Seq: 4, Role: "assistant", Kind: "message", TextSnippet: lastAsst, RawFile: "/tmp/s.jsonl", RawOffset: 300, RawLen: 100, CreatedAt: now},
	}
	if err := st.InsertTranscriptEventsBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}

	before, err := st.InspectTranscriptWithOpts(ctx, InspectTranscriptOpts{SessionURI: uri, View: "summary"})
	if err != nil {
		t.Fatalf("summary before compact: %v", err)
	}

	compRep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: -1})
	if err != nil || compRep.RowsCompressed != 4 {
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
	dbPath := filepath.Join(t.TempDir(), "fts-verify.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Now().UnixMilli()
	uri := "lap://codex/verify-s1"
	_ = st.UpsertSession(ctx, &Session{SessionURI: uri, Driver: "codex", Ownership: "observed", Status: "idle", UpdatedAt: now})

	// Row 1: 20 distinct tokens (testing tail mismatch beyond 8th token!).
	row1Text := "w01 w02 w03 w04 w05 w06 w07 w08 w09 w10 w11 w12 w13 w14 w15 w16 w17 w18 w19 w20"
	// Row 2: phrase order test.
	row2Text := "alpha beta gamma delta"
	// Row 3: token frequency test (same distinct tokens & same docsize!).
	row3Text := "echo echo foxtrot"
	// Row 4: compressed cold row + dense 4096-byte snippet.
	row4Text := makeCompressibleSnippet("dense_cjk_测试_token", 45)
	if len(row4Text) > 4096 {
		row4Text = row4Text[:4096]
	}

	evs := []*TranscriptEvent{
		{SessionURI: uri, Seq: 1, Role: "user", Kind: "message", TextSnippet: row1Text, RawFile: "/tmp/v.jsonl", RawOffset: 0, RawLen: 100, CreatedAt: now - 40},
		{SessionURI: uri, Seq: 2, Role: "assistant", Kind: "message", TextSnippet: row2Text, RawFile: "/tmp/v.jsonl", RawOffset: 100, RawLen: 100, CreatedAt: now - 30},
		{SessionURI: uri, Seq: 3, Role: "assistant", Kind: "message", TextSnippet: row3Text, RawFile: "/tmp/v.jsonl", RawOffset: 200, RawLen: 100, CreatedAt: now - 20},
		{SessionURI: uri, Seq: 4, Role: "tool", Kind: "tool_result", TextSnippet: row4Text, RawFile: "/tmp/v.jsonl", RawOffset: 300, RawLen: 4096, CreatedAt: now - 10},
	}
	if err := st.InsertTranscriptEventsBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: -1}); err != nil {
		t.Fatal(err)
	}

	// Clean DB passes full verification.
	cleanRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{})
	if err != nil || !cleanRep.OK || cleanRep.CheckedRows != 4 {
		t.Fatalf("expected clean full verify OK, got %+v err=%v", cleanRep, err)
	}

	// Fault 1: Wrong tail term (15th token replaced, same token count!).
	swappedTail := "w01 w02 w03 w04 w05 w06 w07 w08 w09 w10 w11 w12 w13 w14 WRONG15 w16 w17 w18 w19 w20"
	_, _ = st.sqldb.ExecContext(ctx, `DELETE FROM transcript_fts WHERE rowid = ?`, evs[0].ID)
	_, _ = st.sqldb.ExecContext(ctx, `INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched) VALUES (?, ?, '', '')`, evs[0].ID, swappedTail)
	f1, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{})
	if err != nil || f1.OK || f1.MismatchedRows != 1 {
		t.Fatalf("expected tail-term mismatch caught, got %+v err=%v", f1, err)
	}

	// Fault 2: Inverted phrase order (same token set & same docsize!).
	_, _ = st.sqldb.ExecContext(ctx, `DELETE FROM transcript_fts WHERE rowid = ?`, evs[1].ID)
	_, _ = st.sqldb.ExecContext(ctx, `INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched) VALUES (?, 'beta alpha gamma delta', '', '')`, evs[1].ID)
	f2, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{})
	if err != nil || f2.OK || f2.MismatchedRows != 2 {
		t.Fatalf("expected inverted-phrase mismatch caught (total 2), got %+v err=%v", f2, err)
	}

	// Fault 3: Token frequency shift ("echo echo foxtrot" -> "echo foxtrot foxtrot").
	_, _ = st.sqldb.ExecContext(ctx, `DELETE FROM transcript_fts WHERE rowid = ?`, evs[2].ID)
	_, _ = st.sqldb.ExecContext(ctx, `INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched) VALUES (?, 'echo foxtrot foxtrot', '', '')`, evs[2].ID)
	f3, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{})
	if err != nil || f3.OK || f3.MismatchedRows != 3 {
		t.Fatalf("expected frequency-shift mismatch caught (total 3), got %+v err=%v", f3, err)
	}

	// Fault 4: Missing row (deleted from FTS while present in transcript_events).
	_, _ = st.sqldb.ExecContext(ctx, `DELETE FROM transcript_fts WHERE rowid = ?`, evs[3].ID)
	// Fault 5: Orphan/residual row (present in FTS while absent from transcript_events).
	_, _ = st.sqldb.ExecContext(ctx, `INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched) VALUES (999999, 'ghost residual token', '', '')`)

	fAll, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{})
	if err != nil || fAll.OK || fAll.MissingRows != 1 || fAll.OrphanRows != 1 || fAll.MismatchedRows != 3 {
		t.Fatalf("expected missing=1 orphan=1 mismatched=3, got %+v err=%v", fAll, err)
	}

	// Go-driven rebuild fixes ALL 5 faults cleanly from compressed + plaintext rows!
	rbRep, err := st.RebuildTranscriptFTS(ctx)
	if err != nil || rbRep.RowsIndexed != 4 {
		t.Fatalf("RebuildTranscriptFTS: %+v err=%v", rbRep, err)
	}
	afterRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{})
	if err != nil || !afterRep.OK || afterRep.MissingRows != 0 || afterRep.OrphanRows != 0 || afterRep.MismatchedRows != 0 {
		t.Fatalf("expected clean verify after rebuild, got %+v err=%v", afterRep, err)
	}
	if hits, err := st.SearchTranscripts(ctx, "dense_cjk_测试_token", 5); err != nil || len(hits) != 1 {
		t.Fatalf("expected compressed row searchable after rebuild, got %+v err=%v", hits, err)
	}
}

func TestCompactTranscriptSnippets_BudgetedRespectsExternalWriteLockAndResumes(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "write-lock-budget.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Now().UnixMilli()
	var evs []*TranscriptEvent
	for i := 1; i <= 10; i++ {
		evs = append(evs, &TranscriptEvent{
			SessionURI:  "lap://codex/lock-s1",
			Seq:         i,
			Role:        "tool",
			Kind:        "tool_result",
			TextSnippet: makeCompressibleSnippet(fmt.Sprintf("lock_budget_%d", i), 20),
			RawFile:     "/tmp/lb.jsonl",
			RawOffset:   int64(i * 1500),
			RawLen:      1000,
			CreatedAt:   now + int64(i),
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}

	// Hold an external BEGIN IMMEDIATE write lock on another SQLite connection.
	// Store.Open defaults to busy_timeout=10000ms; budgeted compaction MUST NOT wait 10s!
	writerConn, err := sql.Open("sqlite", "file:"+EscapeSQLiteURIPath(dbPath)+"?_pragma=busy_timeout(500)")
	if err != nil {
		t.Fatal(err)
	}
	defer writerConn.Close()
	wTx, err := writerConn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wTx.ExecContext(ctx, `INSERT OR IGNORE INTO transcript_storage_meta(key, value) VALUES ('external_lock_probe', '1')`); err != nil {
		_ = wTx.Rollback()
		t.Fatal(err)
	}

	t0 := time.Now()
	r1, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents:   -1,
		Budget:            150 * time.Millisecond,
		BatchSize:         5,
		Resume:            true,
		IncrementalVacuum: true,
	})
	elapsed := time.Since(t0)
	if err != nil {
		_ = wTx.Rollback()
		t.Fatalf("expected budgeted compaction to yield cleanly on external write lock, got err=%v", err)
	}
	if !r1.LockBusyStopped || !r1.HasMore || r1.RowsCompressed != 0 || r1.IncrementalVacuumed {
		_ = wTx.Rollback()
		t.Fatalf("expected LockBusyStopped=true HasMore=true RowsCompressed=0 IncrementalVacuumed=false, got %+v", r1)
	}
	if elapsed > 1500*time.Millisecond {
		_ = wTx.Rollback()
		t.Fatalf("budgeted compaction waited too long under external write lock (leaked 10s busy_timeout?): %v", elapsed)
	}
	if err := wTx.Rollback(); err != nil {
		t.Fatal(err)
	}

	// Verify busy_timeout was restored and follow-up compaction resumes cleanly from cursor 0 to finish all 10 rows!
	var restoredBusy int
	if err := st.sqldb.QueryRowContext(ctx, `PRAGMA busy_timeout`).Scan(&restoredBusy); err != nil || restoredBusy < 5000 {
		t.Fatalf("expected busy_timeout restored (>=5000ms), got %d err=%v", restoredBusy, err)
	}

	// Small-DB / no-candidate edge case: default hot window (5000) with only 10 rows -> hotCutoffID=0, saved=0.
	// Even while an external writer holds the write lock, there must be ZERO 0->0 cursor writes and immediate return!
	wTx2, err := writerConn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wTx2.ExecContext(ctx, `INSERT OR IGNORE INTO transcript_storage_meta(key, value) VALUES ('external_lock_probe_2', '1')`); err != nil {
		_ = wTx2.Rollback()
		t.Fatal(err)
	}
	tSmall := time.Now()
	rSmall, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents:   5000,
		Budget:            150 * time.Millisecond,
		Resume:            true,
		IncrementalVacuum: false,
	})
	if err != nil {
		_ = wTx2.Rollback()
		t.Fatalf("small DB no-candidate compact under external lock failed: %v", err)
	}
	if rSmall.LockBusyStopped || rSmall.HasMore || time.Since(tSmall) > 500*time.Millisecond {
		_ = wTx2.Rollback()
		t.Fatalf("expected zero-write instant return on small DB with cursor=0, got %+v in %v", rSmall, time.Since(tSmall))
	}
	if err := wTx2.Rollback(); err != nil {
		t.Fatal(err)
	}

	// Non-zero stale cursor reset under external write lock with finite budget MUST yield within budget!
	if err := writeCompactCursor(ctx, st.sqldb, 99999); err != nil {
		t.Fatal(err)
	}
	wTx3, err := writerConn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wTx3.ExecContext(ctx, `INSERT OR IGNORE INTO transcript_storage_meta(key, value) VALUES ('external_lock_probe_3', '1')`); err != nil {
		_ = wTx3.Rollback()
		t.Fatal(err)
	}
	tStale := time.Now()
	rStale, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents:   5000,
		Budget:            150 * time.Millisecond,
		Resume:            true,
		IncrementalVacuum: false,
	})
	if err != nil {
		_ = wTx3.Rollback()
		t.Fatalf("stale cursor reset under external lock failed: %v", err)
	}
	if !rStale.LockBusyStopped || time.Since(tStale) > 1500*time.Millisecond {
		_ = wTx3.Rollback()
		t.Fatalf("expected budgeted yield on non-zero cursor reset under lock, got %+v in %v", rStale, time.Since(tStale))
	}
	if err := wTx3.Rollback(); err != nil {
		t.Fatal(err)
	}
	// Clear stale cursor cleanly once lock is released.
	if _, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 5000, Resume: true, IncrementalVacuum: false}); err != nil {
		t.Fatal(err)
	}

	r2, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents:   -1,
		Budget:            5 * time.Second,
		BatchSize:         5,
		Resume:            true,
		IncrementalVacuum: true,
	})
	if err != nil {
		t.Fatalf("resume after lock release failed: %v", err)
	}
	if r2.RowsCompressed != 10 || r2.HasMore || r2.LockBusyStopped {
		t.Fatalf("expected all 10 rows compressed on resume, got %+v", r2)
	}
	vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{})
	if err != nil || !vRep.OK {
		t.Fatalf("FTS verify failed after lock-resume compaction: %+v err=%v", vRep, err)
	}
}

func TestConcurrentStore_Compact_CodexUpgrade_Reattribute_And_Decompress(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "concurrent-store.db")
	st1, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st1.Close()

	st2, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	now := time.Now().UnixMilli()
	upURI := "lap://codex/conc-upgrade"
	upFile := "/tmp/conc-upgrade.jsonl"
	parentURI := "lap://codex/conc-parent"
	childURI := "lap://codex/conc-child"
	reFile := "/tmp/conc-reattrib.jsonl"
	for _, uri := range []string{upURI, parentURI, childURI} {
		_ = st1.UpsertSession(ctx, &Session{SessionURI: uri, Driver: "codex", Ownership: "observed", Status: "idle", UpdatedAt: now})
	}

	const upCount = 24
	upOldTexts := make([]string, upCount)
	upNewTexts := make([]string, upCount)
	upEvs := make([]*TranscriptEvent, upCount)
	for i := 0; i < upCount; i++ {
		upOldTexts[i] = makeCompressibleSnippet(fmt.Sprintf("conc_old_up_%02d", i), 18)
		upNewTexts[i] = makeCompressibleSnippet(fmt.Sprintf("conc_new_up_%02d", i), 18)
		upEvs[i] = &TranscriptEvent{
			SessionURI: upURI, TurnID: fmt.Sprintf("u%d", i), Seq: i + 1,
			Role: "tool", Kind: "tool_result", ToolName: "exec",
			TextSnippet: upOldTexts[i], RawFile: upFile,
			RawOffset: int64(i * 1000), RawLen: 800, CreatedAt: now - 1000 + int64(i),
		}
	}
	upSrc := &TranscriptSource{
		SourceID: "codex:jsonl:" + upFile, Driver: "codex", SessionURI: upURI,
		SourceKind: "jsonl", Locator: upFile, CursorToken: fmt.Sprintf("%d", upCount*1000), MtimeMs: now,
	}
	if _, err := st1.CommitTranscriptDelta(ctx, nil, upSrc, upEvs); err != nil {
		t.Fatal(err)
	}

	const reCount = 12
	reOldEvs := make([]*TranscriptEvent, reCount)
	reChildEvs := make([]*TranscriptEvent, reCount)
	for i := 0; i < reCount; i++ {
		reOldEvs[i] = &TranscriptEvent{
			SessionURI: parentURI, TurnID: fmt.Sprintf("p%d", i), Seq: i + 1,
			Role: "tool", Kind: "tool_result", ToolName: "exec",
			TextSnippet: makeCompressibleSnippet(fmt.Sprintf("conc_polluted_parent_%02d", i), 18),
			RawFile:     reFile, RawOffset: int64(i * 1000), RawLen: 800, CreatedAt: now - 500 + int64(i),
		}
		reChildEvs[i] = &TranscriptEvent{
			SessionURI: childURI, TurnID: fmt.Sprintf("c%d", i), Seq: i + 1,
			Role: "tool", Kind: "tool_result", ToolName: "exec",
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

	// Run real concurrent Store API operations from two separate Store handles:
	//   G1: repeated CompactTranscriptSnippets + DecompressAllTranscriptSnippets
	//   G2: sequential Codex in-place upgrades in batches of 4 + ReattributeCodexSourceAtomic
	var wg sync.WaitGroup
	errCh := make(chan error, 4)

	wg.Add(1)
	go func() {
		defer wg.Done()
		for round := 0; round < 4; round++ {
			if _, err := st1.CompactTranscriptSnippets(ctx, CompactOpts{
				HotWindowEvents:   -1,
				BatchSize:         4,
				Budget:            2 * time.Second,
				Resume:            true,
				IncrementalVacuum: false,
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
			nextOff := int64(endIdx * 1000)
			var commitErr error
			for attempt := 0; attempt < 20; attempt++ {
				_, commitErr = st2.CommitCodexInPlaceUpgradeBatch(ctx, CodexUpgradeCommitReq{
					SourceID: upSrc.SourceID, ExpectedSessionURI: upURI, ExpectedLocator: upFile,
					SnapshotCursor: int64(upCount * 1000), PrevMarker: prevMarker,
					NextUpgradeOffset: nextOff, Updates: updates,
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
			return
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Final compaction pass so verification covers compressed state too.
	if _, err := st1.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: -1, BatchSize: 8}); err != nil {
		t.Fatalf("final compact: %v", err)
	}

	// Verify EVERY upgraded event retains its exact new text (never overwritten by stale compact/decompress!).
	gotUp, err := st1.ListTranscriptEvents(ctx, upURI)
	if err != nil || len(gotUp) != upCount {
		t.Fatalf("expected %d upgraded events, got %d err=%v", upCount, len(gotUp), err)
	}
	for i := 0; i < upCount; i++ {
		if gotUp[i].TextSnippet != upNewTexts[i] {
			t.Fatalf("upgraded event %d lost new text after concurrent compact/decompress", i)
		}
	}
	// Verify old polluted parent has 0 events and child has all reattributed events.
	if gotParent, err := st1.ListTranscriptEvents(ctx, parentURI); err != nil || len(gotParent) != 0 {
		t.Fatalf("expected 0 parent events after reattribution, got %d err=%v", len(gotParent), err)
	}
	if gotChild, err := st1.ListTranscriptEvents(ctx, childURI); err != nil || len(gotChild) != reCount {
		t.Fatalf("expected %d child events after reattribution, got %d err=%v", reCount, len(gotChild), err)
	}
	if hits, err := st1.SearchTranscripts(ctx, "conc_polluted_parent_00", 5); err != nil || len(hits) != 0 {
		t.Fatalf("polluted parent token still in FTS: %+v err=%v", hits, err)
	}
	if hits, err := st1.SearchTranscripts(ctx, "conc_new_up_23", 5); err != nil || len(hits) != 1 {
		t.Fatalf("expected final upgraded token searchable: %+v err=%v", hits, err)
	}
	if hits, err := st1.SearchTranscripts(ctx, "conc_clean_child_11", 5); err != nil || len(hits) != 1 {
		t.Fatalf("expected reattributed child token searchable: %+v err=%v", hits, err)
	}

	// Full streaming FTS verification MUST pass with 0 missing, 0 orphan, 0 mismatched!
	vRep, err := st1.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{})
	if err != nil || !vRep.OK {
		t.Fatalf("post-concurrency full FTS verification failed: %+v err=%v", vRep, err)
	}
}

func TestTranscriptCompressionMigration_MidMigrationFailureRollsBackCleanly(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "mid-fail-v8.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, 8); err != nil {
		t.Fatalf("apply v8: %v", err)
	}

	now := time.Now().UnixMilli()
	const totalRows = 4500 // spans 3 batches of 2,000 rows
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
	_ = rawDB.Close()

	// Inject a hard error right after batch 1 (2,000 rows already deleted from legacy table and inserted into v9).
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

	// Verify the failed single-tx migration rolled back COMPLETELY:
	// schema is still v8, all 4,500 legacy rows & legacy FTS are untouched, no v9 temp tables remain!
	checkDB, err := sql.Open("sqlite", "file:"+EscapeSQLiteURIPath(dbPath)+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	var ver int64
	if err := checkDB.QueryRow(`SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`).Scan(&ver); err != nil || ver != 8 {
		_ = checkDB.Close()
		t.Fatalf("expected schema version still 8 after rollback, got %d err=%v", ver, err)
	}
	var cnt int
	if err := checkDB.QueryRow(`SELECT COUNT(*) FROM transcript_events`).Scan(&cnt); err != nil || cnt != totalRows {
		_ = checkDB.Close()
		t.Fatalf("expected all %d legacy rows intact after rollback, got %d err=%v", totalRows, cnt, err)
	}
	var leftover int
	if err := checkDB.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE name IN ('transcript_events_normalized_tmp', 'transcript_session_refs')`).Scan(&leftover); err != nil || leftover != 0 {
		_ = checkDB.Close()
		t.Fatalf("expected no leftover v9 tables after rollback, got %d err=%v", leftover, err)
	}
	_ = checkDB.Close()

	// Verify RO compat reader can still search batch-1 & batch-3 rows on rolled-back v8 DB.
	roSt, mode, err := OpenForReader(ctx, dbPath, OpenForReaderOpts{ReadOnly: true})
	if err != nil || mode != ReaderDBModeROCompat {
		t.Fatalf("open rolled-back v8 RO: mode=%s err=%v", mode, err)
	}
	for _, tok := range []string{"midfail_tok_0001", "midfail_tok_2000", "midfail_tok_4500"} {
		hits, err := roSt.SearchTranscripts(ctx, tok, 5)
		if err != nil || len(hits) != 1 {
			_ = roSt.Close()
			t.Fatalf("expected rolled-back v8 search hit for %s, got %+v err=%v", tok, hits, err)
		}
	}
	_ = roSt.Close()

	// Clear fault hook and retry Open -> upgrades cleanly to v9 with full FTS consistency!
	transcriptCompressionAfterBatchHook = nil
	upgraded, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("retry Open after rollback: %v", err)
	}
	defer upgraded.Close()
	if !upgraded.NormalizedTranscriptSchema() {
		t.Fatalf("expected v9 normalized schema after retry")
	}
	vRep, err := upgraded.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{SampleLimit: 200})
	if err != nil || !vRep.OK || vRep.TotalEvents != totalRows || vRep.TotalFTSDocs != totalRows {
		t.Fatalf("post-retry FTS verification failed: %+v err=%v", vRep, err)
	}
	for _, tok := range []string{"midfail_tok_0001", "midfail_tok_2000", "midfail_tok_2001", "midfail_tok_4500"} {
		hits, err := upgraded.SearchTranscripts(ctx, tok, 5)
		if err != nil || len(hits) != 1 {
			t.Fatalf("post-retry v9 search hit missing for %s: %+v err=%v", tok, hits, err)
		}
	}
}

func TestTranscriptCompressionMigration_LowDiskSpacePreflightProtectsLegacy(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "low-disk-v8.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, 8); err != nil {
		t.Fatalf("apply v8: %v", err)
	}
	now := time.Now().UnixMilli()
	if _, err := rawDB.Exec(`
		INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
		VALUES ('lap://codex/lowdisk', 't1', 1, 'user', 'message', '', '', 'lowdisk_guard_token', '/tmp/ld.jsonl', 0, 19, ?)
	`, now); err != nil {
		t.Fatal(err)
	}
	_ = rawDB.Close()

	origAvail := availableDiskBytesFn
	availableDiskBytesFn = func(string) (uint64, error) { return 1024, nil }
	defer func() { availableDiskBytesFn = origAvail }()

	if st, err := Open(ctx, dbPath); err == nil {
		_ = st.Close()
		t.Fatalf("expected ErrInsufficientDiskSpace on low disk")
	} else if !errors.Is(err, ErrInsufficientDiskSpace) {
		t.Fatalf("expected ErrInsufficientDiskSpace, got %v", err)
	}

	// Verify DB remained untouched at v8 and fully readable in RO compat mode.
	roSt, mode, err := OpenForReader(ctx, dbPath, OpenForReaderOpts{ReadOnly: true})
	if err != nil || mode != ReaderDBModeROCompat {
		t.Fatalf("expected v8 ro_compat after preflight rejection, got mode=%s err=%v", mode, err)
	}
	hits, err := roSt.SearchTranscripts(ctx, "lowdisk_guard_token", 5)
	_ = roSt.Close()
	if err != nil || len(hits) != 1 {
		t.Fatalf("expected v8 search intact after preflight rejection, got %+v err=%v", hits, err)
	}

	// Restore disk space -> Open succeeds cleanly.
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
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, 8); err != nil {
			t.Fatal(err)
		}
		_ = rawDB.Close()

		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("Open empty v8->v9: %v", err)
		}
		defer st.Close()
		ev := &TranscriptEvent{
			SessionURI: "lap://codex/empty", Seq: 1, Role: "user", Kind: "message",
			TextSnippet: "first_after_empty", RawFile: "/tmp/e.jsonl", RawOffset: 0, RawLen: 17, CreatedAt: time.Now().UnixMilli(),
		}
		if err := st.InsertTranscriptEvent(ctx, ev); err != nil {
			t.Fatal(err)
		}
		if ev.ID != 1 {
			t.Fatalf("expected first inserted ID=1 on empty table, got %d", ev.ID)
		}
	})

	t.Run("deleted_tail_preserves_highwater_up_and_down", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "deleted-tail-v8.db")
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, 8); err != nil {
			t.Fatal(err)
		}
		now := time.Now().UnixMilli()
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
		_ = rawDB.Close()

		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("Open deleted-tail v8->v9: %v", err)
		}
		ev := &TranscriptEvent{
			SessionURI: "lap://codex/tail", Seq: 11, Role: "user", Kind: "message",
			TextSnippet: "after_deleted_tail", RawFile: "/tmp/t.jsonl", RawOffset: 110, RawLen: 18, CreatedAt: now + 11,
		}
		if err := st.InsertTranscriptEvent(ctx, ev); err != nil {
			t.Fatal(err)
		}
		if ev.ID != 11 {
			t.Fatalf("expected next ID=11 preserving deleted-tail high-water mark 10, got %d", ev.ID)
		}

		// Delete row 11 too (leaving max(id)=5, seq=11), then test DownTo(8) also preserves seq=11!
		if _, err := st.sqldb.ExecContext(ctx, `DELETE FROM transcript_events WHERE id = 11`); err != nil {
			t.Fatal(err)
		}
		provider, err := newGooseProvider(st.sqldb)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := provider.DownTo(ctx, 8); err != nil {
			t.Fatalf("DownTo(8): %v", err)
		}
		var downSeq int64
		if err := st.sqldb.QueryRowContext(ctx, `SELECT seq FROM sqlite_sequence WHERE name = 'transcript_events'`).Scan(&downSeq); err != nil || downSeq != 11 {
			t.Fatalf("expected DownTo(8) sqlite_sequence.seq=11, got %d err=%v", downSeq, err)
		}
		_ = st.Close()
	})

	t.Run("deleted_all_rows_preserves_highwater", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "deleted-all-v8.db")
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, 8); err != nil {
			t.Fatal(err)
		}
		now := time.Now().UnixMilli()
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
		_ = rawDB.Close()

		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("Open deleted-all v8->v9: %v", err)
		}
		defer st.Close()
		ev := &TranscriptEvent{
			SessionURI: "lap://codex/delall", Seq: 11, Role: "user", Kind: "message",
			TextSnippet: "after_delete_all", RawFile: "/tmp/d.jsonl", RawOffset: 110, RawLen: 16, CreatedAt: now + 11,
		}
		if err := st.InsertTranscriptEvent(ctx, ev); err != nil {
			t.Fatal(err)
		}
		if ev.ID != 11 {
			t.Fatalf("expected next ID=11 after migrating deleted-all table with seq=10, got %d", ev.ID)
		}
	})

	t.Run("non_positive_ids_and_direct_cold_compression_and_nulls", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "direct-compress-v8.db")
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, 8); err != nil {
			t.Fatal(err)
		}
		now := time.Now().UnixMilli()
		tx, err := rawDB.Begin()
		if err != nil {
			t.Fatal(err)
		}
		// Insert explicit negative (-5) and zero (0) IDs plus 5,040 positive rows (so 42 cold rows
		// including -5 and 0 are compressed directly during v9 migration, while newest 5,000 stay plaintext!).
		negText := makeCompressibleSnippet("negative_id_token_xyz", 18)
		zeroText := makeCompressibleSnippet("zero_id_token_xyz", 18)
		if _, err := tx.Exec(`
			INSERT INTO transcript_events (id, session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
			VALUES
				(-5, 'lap://codex/nonpos', NULL, 1, 'tool', 'tool_result', NULL, NULL, ?, '/tmp/np.jsonl', 0, 900, ?),
				(0,  'lap://codex/nonpos', '',   2, 'tool', 'tool_result', '',   '',   ?, '/tmp/np.jsonl', 900, 900, ?)
		`, negText, now-6000, zeroText, now-5999); err != nil {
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
			if i == 10 {
				txt = nil // SQL NULL preserved
			} else if i == 11 {
				txt = "" // empty string preserved
			} else if i <= 40 || i == 5040 {
				txt = makeCompressibleSnippet(fmt.Sprintf("bulk_row_%04d", i), 18)
			} else {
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
		_ = rawDB.Close()

		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("Open direct-compress v8->v9: %v", err)
		}
		defer st.Close()

		// Cold rows: -5, 0, 1..40 excluding NULL (10) and "" (11) = 40 compressed rows directly on migration!
		var compressedCount int
		if err := st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = ?`, SnippetCodecZstd).Scan(&compressedCount); err != nil {
			t.Fatal(err)
		}
		if compressedCount != 40 {
			t.Fatalf("expected 40 cold rows compressed directly during v9 migration, got %d", compressedCount)
		}
		// Newest 5,000 rows (41..5040) must remain plaintext!
		var hotCompressed int
		if err := st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events WHERE id >= 41 AND snippet_codec != 0`).Scan(&hotCompressed); err != nil {
			t.Fatal(err)
		}
		if hotCompressed != 0 {
			t.Fatalf("expected 0 hot rows compressed during migration, got %d", hotCompressed)
		}
		// Verify NULL vs "" preserved cleanly on rows 10 and 11.
		var r10, r11 sql.NullString
		if err := st.sqldb.QueryRowContext(ctx, `SELECT text_snippet FROM transcript_events WHERE id = 10`).Scan(&r10); err != nil || r10.Valid {
			t.Fatalf("expected row 10 text_snippet SQL NULL, got valid=%v val=%q err=%v", r10.Valid, r10.String, err)
		}
		if err := st.sqldb.QueryRowContext(ctx, `SELECT text_snippet FROM transcript_events WHERE id = 11`).Scan(&r11); err != nil || !r11.Valid || r11.String != "" {
			t.Fatalf("expected row 11 text_snippet empty string, got valid=%v val=%q err=%v", r11.Valid, r11.String, err)
		}

		// Verify explicit non-positive IDs (-5 and 0) were indexed in FTS, searchable, verified, rebuilt, and decompressed!
		for _, tok := range []string{"negative_id_token_xyz", "zero_id_token_xyz", "bulk_row_0001", "bulk_row_5040"} {
			hits, err := st.SearchTranscripts(ctx, tok, 5)
			if err != nil || len(hits) != 1 {
				t.Fatalf("expected FTS hit for %s, got %+v err=%v", tok, hits, err)
			}
		}
		vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{SampleLimit: 200})
		if err != nil || !vRep.OK || vRep.TotalEvents != 5042 || vRep.TotalFTSDocs != 5042 {
			t.Fatalf("FTS verify with non-positive IDs failed: %+v err=%v", vRep, err)
		}
		rbRep, err := st.RebuildTranscriptFTS(ctx)
		if err != nil || rbRep.RowsIndexed != 5042 {
			t.Fatalf("FTS rebuild with non-positive IDs failed: %+v err=%v", rbRep, err)
		}
		vRep2, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{SampleLimit: 200})
		if err != nil || !vRep2.OK || vRep2.TotalFTSDocs != 5042 {
			t.Fatalf("post-rebuild FTS verify failed: %+v err=%v", vRep2, err)
		}
		decCount, err := st.DecompressAllTranscriptSnippets(ctx, 15)
		if err != nil || decCount != 40 {
			t.Fatalf("DecompressAllTranscriptSnippets with non-positive IDs: count=%d err=%v", decCount, err)
		}
	})

	t.Run("non_positive_ids_full_unsampled_verify_and_roundtrip", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "nonpos-full-v8.db")
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, 8); err != nil {
			t.Fatal(err)
		}
		now := time.Now().UnixMilli()
		negText := makeCompressibleSnippet("unsampled_neg_id_tok", 14)
		zeroText := makeCompressibleSnippet("unsampled_zero_id_tok", 14)
		posText := makeCompressibleSnippet("unsampled_pos_id_tok", 14)
		if _, err := rawDB.Exec(`
			INSERT INTO transcript_events (id, session_uri, seq, role, kind, text_snippet, raw_file, raw_offset, raw_len, created_at)
			VALUES
				(-5, 'lap://codex/npfull', 1, 'tool', 'tool_result', ?, '/tmp/npf.jsonl', 0, 700, ?),
				(0,  'lap://codex/npfull', 2, 'tool', 'tool_result', ?, '/tmp/npf.jsonl', 700, 700, ?),
				(1,  'lap://codex/npfull', 3, 'tool', 'tool_result', ?, '/tmp/npf.jsonl', 1400, 700, ?)
		`, negText, now-30, zeroText, now-20, posText, now-10); err != nil {
			t.Fatal(err)
		}
		_ = rawDB.Close()

		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{})
		if err != nil || !vRep.OK || vRep.TotalEvents != 3 || vRep.CheckedRows != 3 {
			t.Fatalf("unsampled FTS verify failed on non-positive IDs: %+v err=%v", vRep, err)
		}
		rbRep, err := st.RebuildTranscriptFTS(ctx)
		if err != nil || rbRep.RowsIndexed != 3 {
			t.Fatalf("FTS rebuild failed on non-positive IDs: %+v err=%v", rbRep, err)
		}
		vRep2, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{})
		if err != nil || !vRep2.OK || vRep2.CheckedRows != 3 {
			t.Fatalf("post-rebuild unsampled FTS verify failed: %+v err=%v", vRep2, err)
		}
		for _, tok := range []string{"unsampled_neg_id_tok", "unsampled_zero_id_tok", "unsampled_pos_id_tok"} {
			hits, err := st.SearchTranscripts(ctx, tok, 5)
			if err != nil || len(hits) != 1 {
				t.Fatalf("expected FTS hit for %s: %+v err=%v", tok, hits, err)
			}
		}
	})
}

func TestMaybeAutoCompactTranscripts_DrainCooldownDisableAndLockSafety(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "auto-compact.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// 1. Small DB (<= HotWindowEvents): zero writes, must not stall even under external write lock.
	for i := 1; i <= 10; i++ {
		if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
			SessionURI:  "lap://codex/auto-small",
			Seq:         i,
			Role:        "tool",
			Kind:        "tool_result",
			TextSnippet: makeCompressibleSnippet(fmt.Sprintf("small_%02d", i), 14),
			RawFile:     "/tmp/auto-small.jsonl",
			RawOffset:   int64(i * 700),
			RawLen:      700,
			CreatedAt:   int64(1000 + i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	writerDB, err := sql.Open("sqlite", dbPath+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer writerDB.Close()
	wTx, err := writerDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wTx.ExecContext(ctx, `INSERT OR IGNORE INTO transcript_storage_meta(key, value) VALUES ('lock_probe_small', '1')`); err != nil {
		_ = wTx.Rollback()
		t.Fatal(err)
	}
	t0 := time.Now()
	repSmall, ranSmall, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget:          150 * time.Millisecond,
		Cooldown:        15 * time.Minute,
		HotWindowEvents: 5000,
	})
	if err != nil {
		_ = wTx.Rollback()
		t.Fatalf("small DB auto-compact under lock failed: %v", err)
	}
	if ranSmall || repSmall != nil || time.Since(t0) > 500*time.Millisecond {
		_ = wTx.Rollback()
		t.Fatalf("expected fast zero-write skip on small DB, got ran=%v rep=%+v elapsed=%v", ranSmall, repSmall, time.Since(t0))
	}
	if err := wTx.Rollback(); err != nil {
		t.Fatal(err)
	}

	// 2. Add cold rows beyond HotWindowEvents=5, verify multi-pass drain ignores cooldown while cursor > 0,
	//    then enters O(1) zero-write cooldown once complete, and re-runs once cooldown expires.
	for i := 11; i <= 35; i++ {
		if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
			SessionURI:  "lap://codex/auto-drain",
			Seq:         i,
			Role:        "tool",
			Kind:        "tool_result",
			TextSnippet: makeCompressibleSnippet(fmt.Sprintf("auto_row_%03d", i), 16),
			RawFile:     "/tmp/auto-drain.jsonl",
			RawOffset:   int64(i * 800),
			RawLen:      800,
			CreatedAt:   int64(2000 + i),
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Kill switch must skip without touching rows.
	t.Setenv(autoCompactDisableEnvKey, "1")
	if repOff, ranOff, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget:          2 * time.Second,
		Cooldown:        15 * time.Minute,
		HotWindowEvents: 5,
	}); err != nil || ranOff || repOff != nil {
		t.Fatalf("expected kill switch to skip auto-compact, got ran=%v rep=%+v err=%v", ranOff, repOff, err)
	}
	t.Setenv(autoCompactDisableEnvKey, "")

	fakeNow := time.Unix(1_700_000_000, 0)
	nowFn := func() time.Time { return fakeNow }

	// Seed a non-zero cursor and recent last-completed timestamp to verify mid-drain ignores cooldown!
	if err := writeCompactCursor(ctx, st.sqldb, 5); err != nil {
		t.Fatal(err)
	}
	if err := writeAutoCompactLastCompletedMsBounded(ctx, st.sqldb, fakeNow.UnixMilli(), time.Second); err != nil {
		t.Fatal(err)
	}
	repMid, ranMid, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget:          2 * time.Second,
		Cooldown:        15 * time.Minute,
		HotWindowEvents: 5,
		BatchSize:       10,
		Now:             nowFn,
	})
	if err != nil || !ranMid || repMid == nil || repMid.RowsCompressed == 0 {
		t.Fatalf("expected non-zero cursor to bypass cooldown and compress cold rows, got ran=%v rep=%+v err=%v", ranMid, repMid, err)
	}

	// Complete any remaining cold rows (rows 1..5 were before seeded cursor).
	fakeNow = fakeNow.Add(20 * time.Minute)
	repFull, ranFull, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget:          2 * time.Second,
		Cooldown:        15 * time.Minute,
		HotWindowEvents: 5,
		BatchSize:       10,
		Now:             nowFn,
	})
	if err != nil || !ranFull || repFull == nil || repFull.HasMore {
		t.Fatalf("expected full sweep after cooldown expiry, got ran=%v rep=%+v err=%v", ranFull, repFull, err)
	}

	// Verify 30 cold rows compressed, 5 newest hot rows remain plaintext.
	var compCount, plainCount int
	if err := st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 1`).Scan(&compCount); err != nil {
		t.Fatal(err)
	}
	if err := st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 0`).Scan(&plainCount); err != nil {
		t.Fatal(err)
	}
	if compCount != 30 || plainCount != 5 {
		t.Fatalf("expected 30 compressed + 5 hot plaintext rows, got compressed=%d plain=%d", compCount, plainCount)
	}

	// Inside cooldown: must return (nil, false, nil) immediately with ZERO writes even under external write lock!
	fakeNow = fakeNow.Add(5 * time.Minute)
	wTx2, err := writerDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wTx2.ExecContext(ctx, `INSERT OR IGNORE INTO transcript_storage_meta(key, value) VALUES ('lock_probe_cool', '1')`); err != nil {
		_ = wTx2.Rollback()
		t.Fatal(err)
	}
	repCool, ranCool, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget:          150 * time.Millisecond,
		Cooldown:        15 * time.Minute,
		HotWindowEvents: 5,
		Now:             nowFn,
	})
	_ = wTx2.Rollback()
	if err != nil || ranCool || repCool != nil {
		t.Fatalf("expected O(1) skip during cooldown, got ran=%v rep=%+v err=%v", ranCool, repCool, err)
	}

	// Cooldown=0 bypasses cooldown (used by explicit maintenance passes like `agents gc` / MCP broker).
	repMaint, ranMaint, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget:          time.Second,
		Cooldown:        0,
		HotWindowEvents: 5,
		Now:             nowFn,
	})
	if err != nil || !ranMaint || repMaint == nil {
		t.Fatalf("expected Cooldown=0 to run immediately, got ran=%v rep=%+v err=%v", ranMaint, repMaint, err)
	}

	// FTS must stay 100% consistent after auto-compaction.
	vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{})
	if err != nil || !vRep.OK {
		t.Fatalf("FTS verify failed after auto-compact: %+v err=%v", vRep, err)
	}
}

func TestDowngradeLegacyTranscriptSchema_RoundtripAndPreflight(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "downgrade-roundtrip.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	wantSnippets := make(map[int]string)
	for i := 1; i <= 15; i++ {
		txt := makeCompressibleSnippet(fmt.Sprintf("downgrade_tok_%02d", i), 16)
		wantSnippets[i] = txt
		if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
			SessionURI:  "lap://codex/downgrade-s1",
			Seq:         i,
			Role:        "tool",
			Kind:        "tool_result",
			TextSnippet: txt,
			RawFile:     "/tmp/downgrade.jsonl",
			RawOffset:   int64(i * 800),
			RawLen:      800,
			CreatedAt:   int64(3000 + i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	cRep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 5, Level: CompressionLevelFast})
	if err != nil || cRep.RowsCompressed != 10 {
		t.Fatalf("expected 10 compressed rows before downgrade, got %+v err=%v", cRep, err)
	}

	// Disk space preflight rejection must account for expanded plaintext/refs/WAL
	// (strictly greater than compressed db+wal estimate) and leave v9 schema, compressed
	// rows, and compaction cursor completely untouched.
	if err := writeCompactCursor(ctx, st.sqldb, 777); err != nil {
		t.Fatal(err)
	}
	dbBytes := fileSizeOrZero(dbPath) + fileSizeOrZero(dbPath+"-wal")
	compressedOnlyReq := requiredTranscriptCompressionFreeBytes(dbBytes)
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
	if !errors.Is(lowErr, ErrInsufficientDiskSpace) {
		t.Fatalf("expected ErrInsufficientDiskSpace on expanded downgrade preflight, got %v", lowErr)
	}
	if !st.NormalizedTranscriptSchema() {
		t.Fatalf("expected schema to remain normalized after disk-space preflight rejection")
	}
	var stillCompressed int
	if err := st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 1`).Scan(&stillCompressed); err != nil || stillCompressed != 10 {
		t.Fatalf("expected all 10 compressed rows untouched after preflight rejection, got %d err=%v", stillCompressed, err)
	}
	if cur, curErr := readCompactCursor(ctx, st.sqldb); curErr != nil || cur != 777 {
		t.Fatalf("expected compact cursor 777 untouched after preflight rejection, got %d err=%v", cur, curErr)
	}

	// Real single-tx downgrade: decodes all 10 compressed rows on the fly and downgrades to v8 with full text & FTS intact.
	dRep, err := st.DowngradeLegacyTranscriptSchema(ctx)
	if err != nil {
		t.Fatalf("DowngradeLegacyTranscriptSchema failed: %v", err)
	}
	if dRep.DecompressedRows != 10 || dRep.SchemaVersion != LegacyWritableReaderSchemaVersion {
		t.Fatalf("unexpected downgrade report: %+v", dRep)
	}
	if st.NormalizedTranscriptSchema() {
		t.Fatalf("expected store.NormalizedTranscriptSchema() == false after downgrade")
	}
	// Repeating downgrade on legacy schema must fail cleanly.
	if _, err := st.DowngradeLegacyTranscriptSchema(ctx); err == nil {
		t.Fatalf("expected second downgrade on legacy schema to return error")
	}

	// Verify schema version == 8 and legacy FTS + all 15 rows are intact!
	var ver int64
	if err := st.sqldb.QueryRowContext(ctx, `SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`).Scan(&ver); err != nil || ver != LegacyWritableReaderSchemaVersion {
		t.Fatalf("expected goose version %d, got %d err=%v", LegacyWritableReaderSchemaVersion, ver, err)
	}
	for seq, want := range wantSnippets {
		var got string
		if err := st.sqldb.QueryRowContext(ctx, `SELECT text_snippet FROM transcript_events WHERE session_uri = 'lap://codex/downgrade-s1' AND seq = ?`, seq).Scan(&got); err != nil {
			t.Fatalf("read legacy row seq=%d: %v", seq, err)
		}
		if got != want {
			t.Fatalf("row seq=%d snippet mismatch after downgrade", seq)
		}
	}
	hits, err := st.SearchTranscripts(ctx, "downgrade_tok_01", 5)
	if err != nil || len(hits) != 1 {
		t.Fatalf("expected legacy FTS search to find downgrade_tok_01, got %+v err=%v", hits, err)
	}
}

func TestDowngradeLegacyTranscriptSchema_RejectsDanglingRefsAndSerializesOnMigrateLock(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name      string
		deleteSQL string
		wantErr   string
	}{
		{
			name:      "dangling_session_ref",
			deleteSQL: `DELETE FROM transcript_session_refs WHERE session_uri = 'lap://codex/dangle-s2'`,
			wantErr:   "missing transcript_session_refs",
		},
		{
			name:      "dangling_path_ref",
			deleteSQL: `DELETE FROM transcript_path_refs WHERE raw_file = '/tmp/dangle-2.jsonl'`,
			wantErr:   "missing transcript_path_refs",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), tc.name+".db")
			st, err := Open(ctx, dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()

			for i, uri := range []string{"lap://codex/dangle-s1", "lap://codex/dangle-s2"} {
				if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
					SessionURI:  uri,
					Seq:         1,
					Role:        "user",
					Kind:        "message",
					TextSnippet: fmt.Sprintf("dangling_ref_token_%d", i+1),
					RawFile:     fmt.Sprintf("/tmp/dangle-%d.jsonl", i+1),
					RawOffset:   0,
					RawLen:      50,
					CreatedAt:   int64(1000 + i),
				}); err != nil {
					t.Fatal(err)
				}
			}

			// Temporarily disable FK to inject a dangling lookup ref, then re-enable FK.
			if _, err := st.sqldb.ExecContext(ctx, `PRAGMA foreign_keys = OFF`); err != nil {
				t.Fatal(err)
			}
			if _, err := st.sqldb.ExecContext(ctx, tc.deleteSQL); err != nil {
				t.Fatal(err)
			}
			if _, err := st.sqldb.ExecContext(ctx, `PRAGMA foreign_keys = ON`); err != nil {
				t.Fatal(err)
			}

			_, downErr := st.DowngradeLegacyTranscriptSchema(ctx)
			if downErr == nil || !strings.Contains(downErr.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, downErr)
			}
			// Atomic rollback MUST preserve v9 schema and both original transcript_events rows!
			if !st.NormalizedTranscriptSchema() {
				t.Fatalf("expected schema to remain normalized after failed downgrade")
			}
			var count int
			if err := st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events`).Scan(&count); err != nil || count != 2 {
				t.Fatalf("expected both original rows preserved after rollback, got %d err=%v", count, err)
			}
			var ver int64
			if err := st.sqldb.QueryRowContext(ctx, `SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`).Scan(&ver); err != nil || ver != CurrentReaderSchemaVersion {
				t.Fatalf("expected schema version %d preserved, got %d err=%v", CurrentReaderSchemaVersion, ver, err)
			}
		})
	}

	// Verify DowngradeLegacyTranscriptSchema acquires withMigrationLock (blocks while held).
	t.Run("migration_lock_serialization", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "downgrade-lock.db")
		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
			SessionURI: "lap://codex/lock-s1", Seq: 1, Role: "user", Kind: "message",
			TextSnippet: "lock serialization test", RawFile: "/tmp/l.jsonl", RawOffset: 0, RawLen: 20, CreatedAt: 1000,
		}); err != nil {
			t.Fatal(err)
		}

		locked := make(chan struct{})
		release := make(chan struct{})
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
		dbPath := filepath.Join(t.TempDir(), "down-corrupt-zstd.db")
		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		for i := 1; i <= 15; i++ {
			if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
				SessionURI:  "lap://codex/corrupt-down",
				Seq:         i,
				Role:        "tool",
				Kind:        "tool_result",
				TextSnippet: makeCompressibleSnippet(fmt.Sprintf("corrupt_down_tok_%02d", i), 16),
				RawFile:     "/tmp/corrupt-down.jsonl",
				RawOffset:   int64(i * 800),
				RawLen:      800,
				CreatedAt:   int64(1000 + i),
			}); err != nil {
				t.Fatal(err)
			}
		}
		cRep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 5, Level: CompressionLevelFast})
		if err != nil || cRep.RowsCompressed != 10 {
			t.Fatalf("expected 10 compressed rows, got %+v err=%v", cRep, err)
		}
		if err := writeCompactCursor(ctx, st.sqldb, 8000); err != nil {
			t.Fatal(err)
		}
		// Corrupt the 5th compressed row's Zstd blob.
		if _, err := st.sqldb.ExecContext(ctx, `UPDATE transcript_events SET snippet_blob = X'deadbeef010203' WHERE id = 5`); err != nil {
			t.Fatal(err)
		}

		if _, err := st.DowngradeLegacyTranscriptSchema(ctx); err == nil || !strings.Contains(err.Error(), "decode") {
			t.Fatalf("expected decode error on corrupt Zstd blob, got %v", err)
		}
		// Full atomic rollback: schema stays v9, all 10 compressed rows remain snippet_codec=1, cursor stays 8000!
		if !st.NormalizedTranscriptSchema() {
			t.Fatalf("expected schema to remain normalized after corrupt-blob downgrade failure")
		}
		var total, comp int
		_ = st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events`).Scan(&total)
		_ = st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 1`).Scan(&comp)
		if total != 15 || comp != 10 {
			t.Fatalf("expected 15 total and 10 compressed rows preserved after rollback, got total=%d comp=%d", total, comp)
		}
		if cur, err := readCompactCursor(ctx, st.sqldb); err != nil || cur != 8000 {
			t.Fatalf("expected compact cursor 8000 preserved after rollback, got %d err=%v", cur, err)
		}
	})

	t.Run("mid_batch_failure_after_2000_rows_rolls_back_atomically", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "down-midbatch.db")
		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		const totalRows = 2400
		events := make([]*TranscriptEvent, 0, totalRows)
		payload := makeCompressibleSnippet("midbatch_down_tok", 14)
		for i := 1; i <= totalRows; i++ {
			events = append(events, &TranscriptEvent{
				SessionURI:  "lap://codex/midbatch-down",
				Seq:         i,
				Role:        "tool",
				Kind:        "tool_result",
				TextSnippet: fmt.Sprintf("%s_%04d", payload, i),
				RawFile:     "/tmp/midbatch-down.jsonl",
				RawOffset:   int64(i * 750),
				RawLen:      750,
				CreatedAt:   int64(2000 + i),
			})
		}
		if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
			t.Fatal(err)
		}
		cRep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{HotWindowEvents: 400, Level: CompressionLevelFast})
		if err != nil || cRep.RowsCompressed != 2000 {
			t.Fatalf("expected 2000 compressed rows, got %+v err=%v", cRep, err)
		}
		if err := writeCompactCursor(ctx, st.sqldb, 1234); err != nil {
			t.Fatal(err)
		}

		// Inject failure right after the first 2,000-row batch has been deleted from v9 & inserted into legacy tmp!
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

		// Verify 100% atomic rollback: all 2,400 rows, all 2,000 compressed rows, cursor=1234, v9 FTS intact!
		var total, comp int
		_ = st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events`).Scan(&total)
		_ = st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 1`).Scan(&comp)
		if total != totalRows || comp != 2000 {
			t.Fatalf("mid-batch rollback lost rows/compression: total=%d comp=%d", total, comp)
		}
		if cur, err := readCompactCursor(ctx, st.sqldb); err != nil || cur != 1234 {
			t.Fatalf("mid-batch rollback modified cursor: got %d err=%v", cur, err)
		}
		vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{SampleLimit: 200})
		if err != nil || !vRep.OK {
			t.Fatalf("v9 FTS damaged after mid-batch downgrade rollback: %+v err=%v", vRep, err)
		}

		// Now run real single-tx downgrade across >2,000 rows without injected error -> succeeds cleanly!
		dRep, err := st.DowngradeLegacyTranscriptSchema(ctx)
		if err != nil || dRep.DecompressedRows != 2000 || dRep.SchemaVersion != LegacyWritableReaderSchemaVersion {
			t.Fatalf("clean multi-batch single-tx downgrade failed: rep=%+v err=%v", dRep, err)
		}
		var v8Total int
		if err := st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events`).Scan(&v8Total); err != nil || v8Total != totalRows {
			t.Fatalf("expected %d rows after v8 downgrade, got %d err=%v", totalRows, v8Total, err)
		}
		hits, err := st.SearchTranscripts(ctx, "midbatch_down_tok", 5)
		if err != nil || len(hits) == 0 {
			t.Fatalf("expected legacy v8 FTS hits after multi-batch downgrade, got %+v err=%v", hits, err)
		}
	})
}

func TestMaybeAutoCompactTranscripts_ExactHotWindowWithFreelistZeroWrites(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "exact-5k-freelist.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Insert 5,040 rows and delete 40 rows -> EXACTLY 5,000 rows WITH freelist pages > 0!
	events := make([]*TranscriptEvent, 0, 5040)
	payload := makeCompressibleSnippet("exact5k", 14)
	for i := 1; i <= 5040; i++ {
		events = append(events, &TranscriptEvent{
			SessionURI:  "lap://codex/exact5k",
			Seq:         i,
			Role:        "tool",
			Kind:        "tool_result",
			TextSnippet: payload,
			RawFile:     "/tmp/exact5k.jsonl",
			RawOffset:   int64(i * 700),
			RawLen:      700,
			CreatedAt:   int64(1000 + i),
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
		t.Fatal(err)
	}
	// Delete 40 rows directly (leaving exactly 5,000 rows and non-zero freelist pages).
	if _, err := st.sqldb.ExecContext(ctx, `DELETE FROM transcript_events WHERE id <= 40`); err != nil {
		t.Fatal(err)
	}
	var rowCount int
	var freeBefore int64
	_ = st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events`).Scan(&rowCount)
	_ = st.sqldb.QueryRowContext(ctx, `PRAGMA freelist_count`).Scan(&freeBefore)
	if rowCount != 5000 || freeBefore == 0 {
		t.Fatalf("precondition failed: expected 5000 rows with freelist > 0, got rows=%d free=%d", rowCount, freeBefore)
	}

	// Hold an external SQLite write lock to prove ZERO writes occur on exact 5,000 rows!
	writerDB, err := sql.Open("sqlite", dbPath+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer writerDB.Close()
	wTx, err := writerDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wTx.ExecContext(ctx, `INSERT OR IGNORE INTO transcript_storage_meta(key, value) VALUES ('exact5k_lock', '1')`); err != nil {
		_ = wTx.Rollback()
		t.Fatal(err)
	}

	t0 := time.Now()
	repAuto, ranAuto, err := st.MaybeAutoCompactTranscripts(ctx, AutoCompactOpts{
		Budget:          150 * time.Millisecond,
		Cooldown:        15 * time.Minute,
		HotWindowEvents: 5000,
	})
	if err != nil || ranAuto || repAuto != nil || time.Since(t0) > 400*time.Millisecond {
		_ = wTx.Rollback()
		t.Fatalf("exact 5000 rows auto-compact must skip with zero writes, got ran=%v rep=%+v err=%v elapsed=%v", ranAuto, repAuto, err, time.Since(t0))
	}

	t1 := time.Now()
	repComp, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
		HotWindowEvents:   5000,
		Budget:            150 * time.Millisecond,
		Resume:            true,
		IncrementalVacuum: true,
	})
	_ = wTx.Rollback()
	if err != nil || repComp.HotCutoffID != 0 || repComp.IncrementalVacuumed || repComp.LockBusyStopped || time.Since(t1) > 400*time.Millisecond {
		t.Fatalf("exact 5000 rows budgeted compact must do zero writes/vacuum, got %+v err=%v elapsed=%v", repComp, err, time.Since(t1))
	}
	lastMs, err := readAutoCompactLastCompletedMs(ctx, st.sqldb)
	if err != nil || lastMs != 0 {
		t.Fatalf("expected no cooldown timestamp written at exact 5000 rows, got %d err=%v", lastMs, err)
	}
}

func TestVerifyTranscriptFTSConsistency_UniformSamplingCoversHeadAndTail(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "uniform-sample-tail.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Insert 199 rows with SampleLimit=100 (same 2*K-1 boundary as 1999 rows with default
	// SampleLimit=1000, where integer stride N/K == 1 used to check only the first K rows
	// and never inspected rows K+1..N).
	const totalRows = 199
	const sampleLimit = 100
	events := make([]*TranscriptEvent, 0, totalRows)
	for i := 1; i <= totalRows; i++ {
		events = append(events, &TranscriptEvent{
			SessionURI:  "lap://codex/sample-tail",
			Seq:         i,
			Role:        "user",
			Kind:        "message",
			TextSnippet: fmt.Sprintf("uniform sample row token_%04d ok", i),
			RawFile:     "/tmp/sample-tail.jsonl",
			RawOffset:   int64(i * 64),
			RawLen:      64,
			CreatedAt:   int64(1000 + i),
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
		t.Fatal(err)
	}

	// Healthy DB with SampleLimit=100 checks exactly 100 rows cleanly.
	healthyRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{SampleLimit: sampleLimit})
	if err != nil || !healthyRep.OK || healthyRep.CheckedRows != sampleLimit {
		t.Fatalf("expected healthy 199-row DB sampled(100) to pass with checked=100, got %+v err=%v", healthyRep, err)
	}

	// Corrupt the VERY LAST row (row #199) in transcript_fts -> MUST be caught by SampleLimit=100!
	var tailID int64
	if err := st.sqldb.QueryRowContext(ctx, `SELECT MAX(id) FROM transcript_events`).Scan(&tailID); err != nil {
		t.Fatal(err)
	}
	if _, err := st.sqldb.ExecContext(ctx, `DELETE FROM transcript_fts WHERE rowid = ?`, tailID); err != nil {
		t.Fatal(err)
	}
	if _, err := st.sqldb.ExecContext(ctx, `INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched) VALUES (?, 'uniform sample row corrupted_tail ok', '', '')`, tailID); err != nil {
		t.Fatal(err)
	}

	tailRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{SampleLimit: sampleLimit})
	if err != nil {
		t.Fatalf("verify tail corruption errored: %v", err)
	}
	if tailRep.OK || tailRep.CheckedRows != sampleLimit || tailRep.MismatchedRows != 1 {
		t.Fatalf("expected uniform sampling(100) on 199 rows to catch tail row corruption, got %+v", tailRep)
	}
}

func TestCompactTranscriptSnippets_SparseCandidatesAdvanceCursorAcrossEmptyPages(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "sparse-candidates.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// 1,200 short (non-compressible) rows followed by 1 single compressible row at the very end.
	events := make([]*TranscriptEvent, 0, 1201)
	for i := 1; i <= 1200; i++ {
		events = append(events, &TranscriptEvent{
			SessionURI:  "lap://codex/sparse",
			Seq:         i,
			Role:        "user",
			Kind:        "message",
			TextSnippet: fmt.Sprintf("short row %d", i),
			RawFile:     "/tmp/sparse.jsonl",
			RawOffset:   int64(i * 32),
			RawLen:      32,
			CreatedAt:   int64(1000 + i),
		})
	}
	events = append(events, &TranscriptEvent{
		SessionURI:  "lap://codex/sparse",
		Seq:         1201,
		Role:        "tool",
		Kind:        "tool_result",
		TextSnippet: makeCompressibleSnippet("sparse_tail_needle", 18),
		RawFile:     "/tmp/sparse.jsonl",
		RawOffset:   50000,
		RawLen:      900,
		CreatedAt:   2500,
	})
	if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
		t.Fatal(err)
	}

	// Bounded passes (MaxRows=300, BatchSize=100) MUST advance cursor across every empty page
	// without rescanning from 0, and compress the lone tail candidate on pass 5!
	var prevAfter int64
	compressedTotal := 0
	passes := 0
	for {
		passes++
		if passes > 10 {
			t.Fatalf("sparse compaction failed to converge within 10 passes (prevAfter=%d)", prevAfter)
		}
		rep, err := st.CompactTranscriptSnippets(ctx, CompactOpts{
			HotWindowEvents:   -1,
			Level:             CompressionLevelFast,
			MaxRows:           300,
			BatchSize:         100,
			Budget:            200 * time.Millisecond,
			Resume:            true,
			IncrementalVacuum: false,
		})
		if err != nil {
			t.Fatalf("pass %d failed: %v", passes, err)
		}
		if rep.RowsScanned > 300 {
			t.Fatalf("pass %d exceeded MaxRows=300: scanned=%d", passes, rep.RowsScanned)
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
	vRep, err := st.VerifyTranscriptFTSConsistency(ctx, FTSVerifyOpts{})
	if err != nil || !vRep.OK {
		t.Fatalf("FTS verify failed after sparse compaction: %+v err=%v", vRep, err)
	}
}
