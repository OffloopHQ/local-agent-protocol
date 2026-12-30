package store

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func seedLegacyTranscriptDBForOptimize(t *testing.T, dbPath string, totalEvents int) {
	t.Helper()
	ctx := context.Background()
	// Open raw SQLite with auto_vacuum=NONE to match real pre-compression legacy v8 DBs.
	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open legacy sqlite: %v", err)
	}
	defer sqldb.Close()
	if _, err := sqldb.ExecContext(ctx, `PRAGMA auto_vacuum=NONE; PRAGMA journal_mode=WAL;`); err != nil {
		t.Fatalf("configure legacy sqlite: %v", err)
	}

	if err := applyMigrationsUpToNoLock(ctx, sqldb, dbPath, LegacyWritableReaderSchemaVersion); err != nil {
		t.Fatalf("migrate up to legacy v8: %v", err)
	}
	now := time.Now().UnixMilli()
	if _, err := sqldb.ExecContext(ctx, `
		INSERT INTO sessions (session_uri, driver, ownership, status, capabilities_json, updated_at)
		VALUES ('lap://claude/opt-legacy', 'claude', 'observed', 'idle', '{}', ?)
	`, now); err != nil {
		t.Fatalf("insert session: %v", err)
	}

	tx, err := sqldb.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin seed tx: %v", err)
	}
	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO transcript_events (session_uri, seq, role, kind, text_snippet, files_touched, raw_file, raw_offset, raw_len, created_at)
		VALUES ('lap://claude/opt-legacy', ?, 'assistant', 'message', ?, '[]', '/tmp/opt-legacy.jsonl', ?, 100, ?)
	`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("prepare insert: %v", err)
	}
	pad := strings.Repeat("compressible optimize payload block ", 20)
	for seq := 1; seq <= totalEvents; seq++ {
		body := fmt.Sprintf("opt_legacy_tok_%05d %s", seq, pad)
		// Share raw_offset=100 between seq 1 and 2 so sibling queries verify multi-row groups.
		rawOffset := int64(seq) * 100
		if seq == 2 {
			rawOffset = 100
		}
		if _, err := stmt.ExecContext(ctx, seq, body, rawOffset, now+int64(seq)); err != nil {
			_ = stmt.Close()
			_ = tx.Rollback()
			t.Fatalf("insert event %d: %v", seq, err)
		}
	}
	_ = stmt.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit seed tx: %v", err)
	}
	if _, err := sqldb.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		t.Fatalf("checkpoint legacy seed: %v", err)
	}
}

func TestOptimizePrivateTranscriptStore_AbsentIsNoop(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state.db")

	rep, err := OptimizePrivateTranscriptStore(ctx, dbPath, OptimizeStoreOpts{})
	if err != nil {
		t.Fatalf("OptimizePrivateTranscriptStore(absent): %v", err)
	}
	if rep.Action != "noop" {
		t.Fatalf("expected action=noop, got %q", rep.Action)
	}
	if _, statErr := os.Stat(dbPath); !os.IsNotExist(statErr) {
		t.Fatalf("OptimizePrivateTranscriptStore must never create an absent database")
	}
}

func TestOptimizePrivateTranscriptStore_UpgradeCompactVacuumAndIdempotent(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	const totalEvents = 5_120
	seedLegacyTranscriptDBForOptimize(t, dbPath, totalEvents)

	// 1. Active legacy lease defers upgrade cleanly without mutating schema v8.
	relLease, ok := acquireLegacyLeaseShared(dbPath)
	if !ok {
		t.Fatalf("acquireLegacyLeaseShared failed")
	}
	deferRep, err := OptimizePrivateTranscriptStore(ctx, dbPath, OptimizeStoreOpts{})
	if err != nil {
		relLease()
		t.Fatalf("OptimizePrivateTranscriptStore while legacy lease held: %v", err)
	}
	if deferRep.Action != "deferred_busy" || deferRep.DeferredReason == "" {
		relLease()
		t.Fatalf("expected deferred_busy with reason, got %+v", deferRep)
	}
	relLease()

	// 2. Once lease is released, single Optimize upgrades v8->v9, compresses cold rows,
	// enables auto_vacuum=INCREMENTAL, runs VACUUM, and shrinks disk usage.
	upRep, err := OptimizePrivateTranscriptStore(ctx, dbPath, OptimizeStoreOpts{})
	if err != nil {
		t.Fatalf("OptimizePrivateTranscriptStore upgrade: %v", err)
	}
	if upRep.Action != "upgraded" || upRep.VacuumSkipped != "" {
		t.Fatalf("expected upgraded with vacuum completed, got %+v", upRep)
	}
	if upRep.TotalBytesAfter >= upRep.TotalBytesBefore {
		t.Fatalf("expected total bytes to shrink after upgrade+vacuum: before=%d after=%d",
			upRep.TotalBytesBefore, upRep.TotalBytesAfter)
	}

	st, mode, err := OpenForReader(ctx, dbPath, OpenForReaderOpts{ReadOnly: true})
	if err != nil {
		t.Fatalf("reopen normalized db: %v", err)
	}
	if mode != ReaderDBModeRWIndexed || !st.NormalizedTranscriptSchema() {
		_ = st.Close()
		t.Fatalf("expected normalized schema after upgrade, mode=%s", mode)
	}
	avName, avMode, err := readAutoVacuumMode(ctx, st.sqldb)
	if err != nil || avMode != 2 {
		_ = st.Close()
		t.Fatalf("expected auto_vacuum=INCREMENTAL (2), got %q (%d), err=%v", avName, avMode, err)
	}
	var compressed int
	if err := st.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = ?`, SnippetCodecZstd).Scan(&compressed); err != nil {
		_ = st.Close()
		t.Fatalf("count compressed: %v", err)
	}
	if compressed < 100 {
		_ = st.Close()
		t.Fatalf("expected >=100 compressed cold rows, got %d", compressed)
	}
	// Verify both cold compressed and hot plaintext FTS tokens remain searchable.
	for _, tok := range []string{"opt_legacy_tok_00001", fmt.Sprintf("opt_legacy_tok_%05d", totalEvents)} {
		hits, searchErr := st.SearchTranscripts(ctx, tok, 5)
		if searchErr != nil || len(hits) == 0 {
			_ = st.Close()
			t.Fatalf("expected FTS hit for %q after upgrade, hits=%d err=%v", tok, len(hits), searchErr)
		}
	}
	_ = st.Close()

	// 3. Second call on already-optimized DB is a fast no-op.
	secondRep, err := OptimizePrivateTranscriptStore(ctx, dbPath, OptimizeStoreOpts{})
	if err != nil {
		t.Fatalf("second OptimizePrivateTranscriptStore: %v", err)
	}
	if secondRep.Action != "noop" {
		t.Fatalf("expected second pass action=noop, got %+v", secondRep)
	}
}

func TestOptimizePrivateTranscriptStore_LowDiskSkipsVacuumPreservesUpgrade(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	seedLegacyTranscriptDBForOptimize(t, dbPath, 5_100)

	// Simulate free space strictly BETWEEN the old 1.25x+margin threshold and the
	// conservative SQLite 2x+margin VACUUM threshold (e.g. 1.5x*(DB+WAL)+margin).
	// Migration preflight (1x+margin) must pass, while full VACUUM must be skipped.
	origAvail := availableDiskBytesFn
	availableDiskBytesFn = func(dir string) (uint64, error) {
		cur := fileSizeOrZero(dbPath) + fileSizeOrZero(dbPath+"-wal")
		return uint64(cur + cur/2 + boundedDiskMargin(cur)), nil
	}
	defer func() { availableDiskBytesFn = origAvail }()

	rep, err := OptimizePrivateTranscriptStore(ctx, dbPath, OptimizeStoreOpts{})
	if err != nil {
		t.Fatalf("OptimizePrivateTranscriptStore under 1.5x free disk: %v", err)
	}
	if rep.Action != "upgraded" || rep.VacuumSkipped != "insufficient_disk_space" {
		t.Fatalf("expected upgraded + VacuumSkipped=insufficient_disk_space, got %+v", rep)
	}

	// Confirm schema v9 was preserved while auto_vacuum remains NONE until disk frees up.
	ro, ver, err := openReadOnlyAndInspect(ctx, dbPath, 1500)
	if err != nil {
		t.Fatalf("inspect db: %v", err)
	}
	_, avMode, _ := readAutoVacuumMode(ctx, ro.sqldb)
	_ = ro.Close()
	if ver != CurrentReaderSchemaVersion || avMode != 0 {
		t.Fatalf("expected v%d with auto_vacuum=0 after skipped vacuum, got v%d avMode=%d",
			CurrentReaderSchemaVersion, ver, avMode)
	}

	// Disk space probe failure must also fail-closed for full VACUUM with explicit reason.
	availableDiskBytesFn = func(string) (uint64, error) {
		return 0, fmt.Errorf("statfs simulated failure")
	}
	probeFailRep, err := OptimizePrivateTranscriptStore(ctx, dbPath, OptimizeStoreOpts{})
	if err != nil {
		t.Fatalf("OptimizePrivateTranscriptStore on disk probe failure: %v", err)
	}
	if probeFailRep.Action != "noop" || probeFailRep.VacuumSkipped != "disk_space_check_failed" {
		t.Fatalf("expected noop + VacuumSkipped=disk_space_check_failed, got %+v", probeFailRep)
	}

	// Restore disk space; next Optimize completes the one-time VACUUM and enables INCREMENTAL.
	availableDiskBytesFn = origAvail
	rep2, err := OptimizePrivateTranscriptStore(ctx, dbPath, OptimizeStoreOpts{})
	if err != nil {
		t.Fatalf("follow-up OptimizePrivateTranscriptStore after disk freed: %v", err)
	}
	if rep2.Action != "optimized" || rep2.VacuumSkipped != "" {
		t.Fatalf("expected action=optimized after disk freed, got %+v", rep2)
	}
	ro2, _, err := openReadOnlyAndInspect(ctx, dbPath, 1500)
	if err != nil {
		t.Fatalf("inspect db after vacuum: %v", err)
	}
	_, avMode2, _ := readAutoVacuumMode(ctx, ro2.sqldb)
	_ = ro2.Close()
	if avMode2 != 2 {
		t.Fatalf("expected auto_vacuum=INCREMENTAL (2) after follow-up vacuum, got %d", avMode2)
	}
}

func TestOptimizePrivateTranscriptStore_NormalizedCompactsAndRespectsCompactLock(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state.db")

	// Fresh normalized DB with LAP_DISABLE_AUTO_COMPACT=1 still compresses when Optimize runs.
	t.Setenv("LAP_DISABLE_AUTO_COMPACT", "1")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open fresh store: %v", err)
	}
	now := time.Now().UnixMilli()
	if err := st.UpsertSession(ctx, &Session{
		SessionURI:       "lap://claude/opt-norm",
		Driver:           "claude",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: "{}",
		UpdatedAt:        now,
	}); err != nil {
		_ = st.Close()
		t.Fatalf("upsert session: %v", err)
	}
	pad := strings.Repeat("normalized cold snippet payload ", 20)
	events := make([]*TranscriptEvent, 0, 5_060)
	for seq := 1; seq <= 5_060; seq++ {
		events = append(events, &TranscriptEvent{
			SessionURI:   "lap://claude/opt-norm",
			Seq:          seq,
			Role:         "assistant",
			Kind:         "message",
			TextSnippet:  fmt.Sprintf("norm_tok_%05d %s", seq, pad),
			FilesTouched: "[]",
			CreatedAt:    now + int64(seq),
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
		_ = st.Close()
		t.Fatalf("insert transcript events: %v", err)
	}
	_ = st.Close()

	// Holding compact.lock defers cleanly without error.
	relLock, acquired := tryAcquireCompactLock(dbPath)
	if !acquired {
		t.Fatalf("expected to acquire compact.lock")
	}
	busyRep, err := OptimizePrivateTranscriptStore(ctx, dbPath, OptimizeStoreOpts{})
	relLock()
	if err != nil {
		t.Fatalf("OptimizePrivateTranscriptStore while compact.lock held: %v", err)
	}
	if busyRep.Action != "deferred_busy" || busyRep.DeferredReason != "compact_lock_busy" {
		t.Fatalf("expected deferred_busy/compact_lock_busy, got %+v", busyRep)
	}

	// Releasing compact.lock lets Optimize compress all cold rows even with LAP_DISABLE_AUTO_COMPACT=1.
	optRep, err := OptimizePrivateTranscriptStore(ctx, dbPath, OptimizeStoreOpts{})
	if err != nil {
		t.Fatalf("OptimizePrivateTranscriptStore normalized: %v", err)
	}
	if optRep.Action != "optimized" {
		t.Fatalf("expected action=optimized, got %+v", optRep)
	}

	// Follow-up Optimize is a no-op.
	noopRep, err := OptimizePrivateTranscriptStore(ctx, dbPath, OptimizeStoreOpts{})
	if err != nil {
		t.Fatalf("second OptimizePrivateTranscriptStore normalized: %v", err)
	}
	if noopRep.Action != "noop" {
		t.Fatalf("expected action=noop on already-compacted DB, got %+v", noopRep)
	}
}

func TestListTranscriptEventsPageSnapshot_SurvivesConcurrentLegacyToNormalizedUpgrade(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	const totalEvents = 5_040
	seedLegacyTranscriptDBForOptimize(t, dbPath, totalEvents)

	// 1. Open a read-only Store while the DB is still on legacy schema v8 (no legacy lease).
	roStore, mode, err := OpenForReader(ctx, dbPath, OpenForReaderOpts{ReadOnly: true})
	if err != nil {
		t.Fatalf("OpenForReader(ReadOnly) on legacy v8: %v", err)
	}
	defer roStore.Close()
	if mode != ReaderDBModeROCompat || roStore.NormalizedTranscriptSchema() {
		t.Fatalf("expected legacy ROCompat store before upgrade, mode=%s norm=%v", mode, roStore.NormalizedTranscriptSchema())
	}

	// 2. While roStore stays open, upgrade the database in-place to normalized v9.
	upRep, err := OptimizePrivateTranscriptStore(ctx, dbPath, OptimizeStoreOpts{})
	if err != nil {
		t.Fatalf("OptimizePrivateTranscriptStore while RO connection open: %v", err)
	}
	if upRep.Action != "upgraded" {
		t.Fatalf("expected action=upgraded, got %+v", upRep)
	}

	// 3. Re-using the original pre-upgrade RO connection for paginated Read (events +
	//    line siblings) and single-event snapshots must succeed seamlessly on the v9 schema.
	snap, err := roStore.ListTranscriptEventsPageSnapshot(ctx, "lap://claude/opt-legacy", "claude", 1, 5)
	if err != nil {
		t.Fatalf("ListTranscriptEventsPageSnapshot after concurrent v9 commit: %v", err)
	}
	if len(snap.Events) != 5 || !snap.HasMore || snap.MaxSeq != totalEvents {
		t.Fatalf("unexpected page snapshot after concurrent upgrade: len=%d hasMore=%v maxSeq=%d",
			len(snap.Events), snap.HasMore, snap.MaxSeq)
	}
	if !strings.Contains(snap.Events[0].TextSnippet, "opt_legacy_tok_00001") {
		t.Fatalf("expected decoded cold snippet in event 1, got %q", snap.Events[0].TextSnippet)
	}
	sibKey := RawLineSiblingKey{RawFile: "/tmp/opt-legacy.jsonl", RawOffset: 100}
	if len(snap.Siblings[sibKey]) != 2 {
		t.Fatalf("expected 2 line siblings at offset 100 after concurrent v9 commit, got %d (%+v)",
			len(snap.Siblings[sibKey]), snap.Siblings)
	}

	evSnap, err := roStore.GetTranscriptEventSnapshot(ctx, snap.Events[0].ID)
	if err != nil {
		t.Fatalf("GetTranscriptEventSnapshot after concurrent v9 commit: %v", err)
	}
	if !strings.Contains(evSnap.Event.TextSnippet, "opt_legacy_tok_00001") || len(evSnap.Siblings) != 2 {
		t.Fatalf("unexpected single-event snapshot: snippet=%q siblings=%d", evSnap.Event.TextSnippet, len(evSnap.Siblings))
	}

	codexSnap, err := roStore.GetCodexEventByRawOffsetSnapshot(ctx, "lap://claude/opt-legacy", "/tmp/opt-legacy.jsonl", 100, 1)
	if err != nil {
		t.Fatalf("GetCodexEventByRawOffsetSnapshot after concurrent v9 commit: %v", err)
	}
	if !strings.Contains(codexSnap.Event.TextSnippet, "opt_legacy_tok_00001") || len(codexSnap.Siblings) != 2 {
		t.Fatalf("unexpected raw-offset snapshot: snippet=%q siblings=%d", codexSnap.Event.TextSnippet, len(codexSnap.Siblings))
	}
}
