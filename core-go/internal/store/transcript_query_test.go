package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pressly/goose/v3"

	"github.com/OffloopHQ/local-agent-protocol/spec"
)

func createRealSchemaVersionDB(t *testing.T, dbPath string, targetVersion int64) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		t.Fatal(err)
	}
	sqldb, err := openSQLiteRW(dbPath, 5000)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()

	migFS, err := fs.Sub(spec.MigrationsFS, "v0.1/migrations")
	if err != nil {
		t.Fatal(err)
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, sqldb, migFS)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UpTo(context.Background(), targetVersion); err != nil {
		t.Fatalf("UpTo(%d): %v", targetVersion, err)
	}
}

func readGooseVersion(t *testing.T, dbPath string) int64 {
	t.Helper()
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	var ver int64
	if err := rawDB.QueryRow(`SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`).Scan(&ver); err != nil {
		t.Fatal(err)
	}
	return ver
}

func TestOpenForReader_RealHistoricalSchemasAndBoundaries(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	// 1. Fresh path initializes latest schema (v8) and returns rw_indexed.
	freshPath := filepath.Join(tmp, "fresh", "state.db")
	st, mode, err := OpenForReader(ctx, freshPath, OpenForReaderOpts{})
	if err != nil {
		t.Fatalf("OpenForReader fresh error: %v", err)
	}
	if mode != ReaderDBModeRWIndexed {
		t.Fatalf("expected rw_indexed, got %s", mode)
	}
	st.Close()
	if ver := readGooseVersion(t, freshPath); ver != CurrentReaderSchemaVersion {
		t.Fatalf("expected fresh DB version %d, got %d", CurrentReaderSchemaVersion, ver)
	}

	// 2. Real v4 and v7 schemas open strictly ro_compat without migrating and reject writes.
	for _, targetVer := range []int64{4, 7} {
		dbPath := filepath.Join(tmp, fmt.Sprintf("v%d.db", targetVer))
		createRealSchemaVersionDB(t, dbPath, targetVer)

		roSt, roMode, err := OpenForReader(ctx, dbPath, OpenForReaderOpts{})
		if err != nil {
			t.Fatalf("OpenForReader real v%d error: %v", targetVer, err)
		}
		if roMode != ReaderDBModeROCompat {
			roSt.Close()
			t.Fatalf("expected ro_compat for real v%d, got %s", targetVer, roMode)
		}
		if writeErr := roSt.UpsertSession(ctx, &Session{
			SessionURI:       "lap://codex/write-blocked",
			Driver:           "codex",
			Ownership:        "observed",
			Status:           "stopped",
			CapabilitiesJSON: "{}",
			UpdatedAt:        1,
		}); writeErr == nil {
			roSt.Close()
			t.Fatalf("expected write to fail on ro_compat v%d connection", targetVer)
		}
		roSt.Close()

		if afterVer := readGooseVersion(t, dbPath); afterVer != targetVer {
			t.Fatalf("expected real v%d to remain unmigrated, got v%d", targetVer, afterVer)
		}
	}

	// 3. Real v3 (below MinReadOnlyCompatSchemaVersion) returns ErrDBIncompatible.
	v3Path := filepath.Join(tmp, "v3.db")
	createRealSchemaVersionDB(t, v3Path, 3)
	if _, _, err := OpenForReader(ctx, v3Path, OpenForReaderOpts{}); !errors.Is(err, ErrDBIncompatible) {
		t.Fatalf("expected ErrDBIncompatible for real v3, got %v", err)
	}

	// 4. Future schema version (v99) returns ErrDBIncompatible without mutating DB.
	futurePath := filepath.Join(tmp, "v99.db")
	createRealSchemaVersionDB(t, futurePath, CurrentReaderSchemaVersion)
	rawDB, err := sql.Open("sqlite", futurePath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`INSERT INTO goose_db_version (version_id, is_applied) VALUES (99, 1)`); err != nil {
		t.Fatal(err)
	}
	rawDB.Close()
	if _, _, err := OpenForReader(ctx, futurePath, OpenForReaderOpts{}); !errors.Is(err, ErrDBIncompatible) {
		t.Fatalf("expected ErrDBIncompatible for future v99, got %v", err)
	}

	// 5. Corrupt file returns ErrDBIncompatible.
	corruptPath := filepath.Join(tmp, "corrupt.db")
	if err := os.WriteFile(corruptPath, []byte("not a sqlite file"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := OpenForReader(ctx, corruptPath, OpenForReaderOpts{}); !errors.Is(err, ErrDBIncompatible) {
		t.Fatalf("expected ErrDBIncompatible for corrupt file, got %v", err)
	}
}

func TestWithMigrationLock_RespectsInProcessContextTimeout(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "lock-cancel.db")
	held := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)
		_ = withMigrationLock(context.Background(), dbPath, func() error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held
	defer func() {
		close(release)
		<-done
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := withMigrationLock(ctx, dbPath, func() error { return nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded waiting for in-process migration lock, got %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("in-process migration lock ignored timeout (waited %v)", time.Since(start))
	}
}

func TestSearchTranscriptsRich_MultiDriversFilteredBeforeLimit(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "multi-driver.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Insert 70 high-ranked Claude sessions (> default LIMIT 60) plus 1 Codex session matching the same term.
	for i := 0; i < 70; i++ {
		uri := fmt.Sprintf("lap://claude-code/noise-%03d", i)
		if err := st.UpsertSession(ctx, &Session{
			SessionURI: uri, Driver: "claude-code", Ownership: "observed", Status: "stopped", CapabilitiesJSON: "{}", UpdatedAt: int64(2000 + i),
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
			SessionURI: uri, Seq: 1, Role: "user", Kind: "message",
			TextSnippet: "sharedTerm sharedTerm sharedTerm", RawFile: "/tmp/c.jsonl", RawOffset: 0, RawLen: 10, CreatedAt: int64(2000 + i),
		}); err != nil {
			t.Fatal(err)
		}
	}

	codexURI := "lap://codex/target-1"
	if err := st.UpsertSession(ctx, &Session{
		SessionURI: codexURI, Driver: "codex", Ownership: "observed", Status: "stopped", CapabilitiesJSON: "{}", UpdatedAt: 1000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
		SessionURI: codexURI, Seq: 1, Role: "user", Kind: "message",
		TextSnippet: "sharedTerm", RawFile: "/tmp/codex.jsonl", RawOffset: 0, RawLen: 10, CreatedAt: 1000,
	}); err != nil {
		t.Fatal(err)
	}

	hits, err := st.SearchTranscriptsRich(ctx, SearchOpts{
		Query:             "sharedTerm",
		Drivers:           []string{"codex", "antigravity"},
		Limit:             5,
		MaxHitsPerSession: 1,
	})
	if err != nil {
		t.Fatalf("SearchTranscriptsRich(Drivers) error: %v", err)
	}
	if len(hits) != 1 || hits[0].SessionURI != codexURI {
		t.Fatalf("expected codex hit not crowded out by 70 claude hits, got %+v", hits)
	}

	// Verify continuous CJK substring recall works inside SearchTranscriptsRich with Drivers filter.
	if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
		SessionURI: codexURI, Seq: 2, Role: "user", Kind: "message",
		TextSnippet: "修复登录态刷新竞态 refreshToken", RawFile: "/tmp/codex.jsonl", RawOffset: 11, RawLen: 20, CreatedAt: 1005,
	}); err != nil {
		t.Fatal(err)
	}
	cjkHits, err := st.SearchTranscriptsRich(ctx, SearchOpts{
		Query:             "登录态刷新",
		Drivers:           []string{"codex"},
		Limit:             5,
		MaxHitsPerSession: 1,
	})
	if err != nil || len(cjkHits) != 1 || cjkHits[0].Seq != 2 {
		t.Fatalf("expected CJK fallback hit at seq=2, got hits=%+v err=%v", cjkHits, err)
	}
}

func TestGetSessionExactAndListTranscriptEventsPage(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	uri := "lap://codex/exact-123"
	if err := st.UpsertSession(ctx, &Session{
		SessionURI:       uri,
		Driver:           "codex",
		Ownership:        "observed",
		Status:           "stopped",
		CapabilitiesJSON: `{"title":"Exact session"}`,
		UpdatedAt:        1000,
	}); err != nil {
		t.Fatal(err)
	}

	if sess, err := st.GetSessionExact(ctx, uri); err != nil || sess.SessionURI != uri {
		t.Fatalf("GetSessionExact failed: sess=%+v err=%v", sess, err)
	}
	if _, err := st.GetSessionExact(ctx, "exact-123"); err == nil {
		t.Fatalf("expected GetSessionExact to reject bare ID prefix")
	}

	events := []*TranscriptEvent{
		{SessionURI: uri, Seq: 1, Role: "user", Kind: "message", TextSnippet: "first", RawFile: "/tmp/a.jsonl", RawOffset: 0, RawLen: 10, CreatedAt: 1001},
		{SessionURI: uri, Seq: 2, Role: "assistant", Kind: "message", TextSnippet: "second", RawFile: "/tmp/a.jsonl", RawOffset: 11, RawLen: 10, CreatedAt: 1002},
		{SessionURI: uri, Seq: 3, Role: "assistant", Kind: "tool_call", ToolName: "edit_file", TextSnippet: "third", RawFile: "/tmp/a.jsonl", RawOffset: 11, RawLen: 10, CreatedAt: 1003},
	}
	if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
		t.Fatal(err)
	}

	p1, hasMore, maxSeq, err := st.ListTranscriptEventsPage(ctx, uri, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(p1) != 2 || !hasMore || maxSeq != 3 || p1[0].Seq != 1 || p1[1].Seq != 2 {
		t.Fatalf("unexpected page 1: len=%d hasMore=%v maxSeq=%d", len(p1), hasMore, maxSeq)
	}

	sibs, err := st.ListTranscriptLineSiblings(ctx, uri, []int64{11})
	if err != nil {
		t.Fatal(err)
	}
	got := sibs[RawLineSiblingKey{RawFile: "/tmp/a.jsonl", RawOffset: 11}]
	if len(got) != 2 || got[0].Seq != 2 || got[1].Seq != 3 {
		t.Fatalf("unexpected siblings: %+v", got)
	}
}

func TestOpenForReader_ReadOnlyNoSideEffectsSpecialPathAndCancelClassification(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	// 1. ReadOnly: true on missing DB returns os.ErrNotExist without creating parent dirs, DB, or lock file.
	missingPath := filepath.Join(tmp, "cold", "state.db")
	if _, mode, err := OpenForReader(ctx, missingPath, OpenForReaderOpts{ReadOnly: true}); !errors.Is(err, os.ErrNotExist) || mode != ReaderDBModeDiskFallback {
		t.Fatalf("expected os.ErrNotExist+disk_fallback on cold ReadOnly open, got mode=%s err=%v", mode, err)
	}
	if _, err := os.Stat(filepath.Dir(missingPath)); !os.IsNotExist(err) {
		t.Fatalf("ReadOnly open must not create parent directory, stat err=%v", err)
	}

	// 2. DB path containing '#' and '?' must preserve SQLite URI query parameters (mode=ro, query_only=ON).
	specialDir := filepath.Join(tmp, "dir#1?q")
	if err := os.MkdirAll(specialDir, 0o755); err != nil {
		t.Fatal(err)
	}
	specialPath := filepath.Join(specialDir, "state#v4.db")
	createRealSchemaVersionDB(t, specialPath, 4)

	stRO, mode, err := OpenForReader(ctx, specialPath, OpenForReaderOpts{ReadOnly: true})
	if err != nil || mode != ReaderDBModeROCompat {
		t.Fatalf("expected ro_compat on #/? path, got mode=%s err=%v", mode, err)
	}
	defer stRO.Close()
	if err := stRO.UpsertSession(ctx, &Session{SessionURI: "lap://codex/no-write", Driver: "codex", Ownership: "observed", Status: "stopped", CapabilitiesJSON: "{}", UpdatedAt: 1}); err == nil {
		t.Fatalf("expected read-only enforcement on #/? path")
	}
	if _, err := os.Stat(specialPath + "-migrate.lock"); !os.IsNotExist(err) {
		t.Fatalf("ReadOnly open must not create -migrate.lock")
	}

	// 3. Pre-cancelled context must return context.Canceled, never ErrDBIncompatible.
	cCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := OpenForReader(cCtx, specialPath, OpenForReaderOpts{ReadOnly: true}); !errors.Is(err, context.Canceled) || errors.Is(err, ErrDBIncompatible) {
		t.Fatalf("expected context.Canceled (not ErrDBIncompatible), got %v", err)
	}

	// 4. Atomic fresh open cleans up on pre-cancelled context (leaves no half-migrated file).
	cancelledFresh := filepath.Join(tmp, "cancelled-fresh.db")
	if _, _, err := OpenForReader(cCtx, cancelledFresh, OpenForReaderOpts{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on fresh open, got %v", err)
	}
	if _, err := os.Stat(cancelledFresh); !os.IsNotExist(err) {
		t.Fatalf("cancelled fresh open must not leave state.db behind")
	}

	// 5. IsFTS5SyntaxError does not misclassify broken transcript_fts schema errors as syntax errors.
	if IsFTS5SyntaxError(errors.New("SQL logic error: no such table: transcript_fts")) {
		t.Fatalf("no such table: transcript_fts must not be classified as FTS5 syntax error")
	}
	if IsFTS5SyntaxError(errors.New("SQL logic error: no such column: text_snippet")) {
		t.Fatalf("no such column: text_snippet must not be classified as FTS5 syntax error")
	}
	if !IsFTS5SyntaxError(errors.New("SQL logic error: fts5: syntax error near \"(\"")) {
		t.Fatalf("real fts5 syntax error should still be classified as FTS5 syntax error")
	}
}

func TestSearchTranscriptsRich_UnicodeCaseAndEscapedCwdLike(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "unicode.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	for _, s := range []*Session{
		{SessionURI: "lap://codex/u1", Driver: "codex", Ownership: "observed", Status: "stopped", Cwd: "/work/foo_bar", CapabilitiesJSON: "{}", UpdatedAt: 1000},
		{SessionURI: "lap://codex/u2", Driver: "codex", Ownership: "observed", Status: "stopped", Cwd: "/work/fooXbar", CapabilitiesJSON: "{}", UpdatedAt: 1001},
	} {
		if err := st.UpsertSession(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
		SessionURI: "lap://codex/u1", Seq: 1, Role: "user", Kind: "message",
		TextSnippet: "meeting at café_special_token today", RawFile: "/tmp/u1.jsonl", RawOffset: 0, RawLen: 10, CreatedAt: 1000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
		SessionURI: "lap://codex/u2", Seq: 1, Role: "user", Kind: "message",
		TextSnippet: "meeting at café_special_token today", RawFile: "/tmp/u2.jsonl", RawOffset: 0, RawLen: 10, CreatedAt: 1001,
	}); err != nil {
		t.Fatal(err)
	}

	// Non-ASCII uppercase query ("Café") must still recall lowercase "café" via literal fallback,
	// and CwdSubstring "foo_bar" must NOT wildcard-match "fooXbar".
	hits, err := st.SearchTranscriptsRich(ctx, SearchOpts{
		Query:        "Café_special",
		CwdSubstring: "foo_bar",
		Limit:        5,
	})
	if err != nil {
		t.Fatalf("SearchTranscriptsRich error: %v", err)
	}
	if len(hits) != 1 || hits[0].SessionURI != "lap://codex/u1" {
		t.Fatalf("expected only lap://codex/u1 (escaped '_' + Unicode fallback), got %+v", hits)
	}
}
