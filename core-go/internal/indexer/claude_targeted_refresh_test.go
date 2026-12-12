package indexer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestClaudeTargetedRefresh(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	t.Setenv("LAP_HOME", home)
	t.Setenv("HOME", home)
	t.Setenv("LAP_CLAUDE_HOME", home)
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	st, err := store.Open(ctx, filepath.Join(home, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	dir := filepath.Join(home, "sessions")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	write := func(name, id, status string) {
		t.Helper()
		body := fmt.Sprintf(`{"sessionId":%q,"status":%q,"pid":%d}`, id, status, os.Getpid())
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	const target = "lap://claude-code/target"
	const other = "lap://claude-code/other"
	if err := st.UpsertSession(ctx, &store.Session{SessionURI: target, Driver: "claude-code", Ownership: "observed", Status: "stopped"}); err != nil {
		t.Fatal(err)
	}
	pidName := fmt.Sprintf("%d.json", os.Getpid())
	// The stored PID is absent. Resolve only this session, not the sibling.
	write(pidName, "target", "busy")
	write("sibling.json", "other", "idle")
	check := func(status string) {
		t.Helper()
		if err := EnsureSessionIndexed(ctx, st, target); err != nil {
			t.Fatal(err)
		}
		s, err := st.GetSession(ctx, target)
		if err != nil || s.PID != os.Getpid() || s.Status != status {
			t.Fatalf("unexpected target state: %+v err=%v", s, err)
		}
		if _, err := st.GetSession(ctx, other); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("targeted read synced sibling: %v", err)
		}
	}
	check("running")
	// A cache hit still refreshes the target but never writes or wakes a watcher.
	db, err := sql.Open("sqlite", filepath.Join(home, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	version := func() int {
		t.Helper()
		var v int
		if err := conn.QueryRowContext(ctx, "PRAGMA data_version").Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	v := version()
	before := time.Unix(1000, 0)
	if err := os.Chtimes(st.NotifySignalPath(), before, before); err != nil {
		t.Fatal(err)
	}
	check("running")
	fi, err := os.Stat(st.NotifySignalPath())
	if err != nil || !fi.ModTime().Equal(before) || version() != v {
		t.Fatal("unchanged target was republished")
	}
	// A reused PID path belongs to a different session. Rediscover the correct one.
	write(pidName, "other", "busy")
	write("moved.json", "target", "blocked")
	check("blocked")
	if err := os.Remove(filepath.Join(dir, "moved.json")); err != nil {
		t.Fatal(err)
	}
	if err := EnsureSessionIndexed(ctx, st, target); err != nil {
		t.Fatal(err)
	}
	if row, err := st.GetSession(ctx, target); err != nil || row.PID != 0 || row.Ownership != "observed" || row.Status != "stopped" {
		t.Fatal("a reused PID kept a vanished descriptor session alive")
	}
	syncClaudeSessionDescriptors(ctx, st, home, &SyncReport{})
	if _, err := st.GetSession(ctx, other); err != nil {
		t.Fatalf("full sync failed to discover sibling: %v", err)
	}
}

func TestClaudeReadBatchSnapshotAndCancellation(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	t.Setenv("LAP_HOME", home)
	t.Setenv("LAP_CLAUDE_HOME", home)
	st, err := store.Open(ctx, filepath.Join(home, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	dir := filepath.Join(home, "sessions")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	const prefix = "lap://claude-code/"
	for _, id := range []string{"alpha", "beta"} {
		if err := st.UpsertSession(ctx, &store.Session{SessionURI: prefix + id, Driver: "claude-code", Ownership: "observed", Status: "stopped"}); err != nil {
			t.Fatal(err)
		}
		body := fmt.Sprintf(`{"sessionId":%q,"pid":%d,"status":"busy"}`, id, os.Getpid())
		if err := os.WriteFile(filepath.Join(dir, id+".json"), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var batch SessionReadBatch
	if err := batch.ResolveAndIndex(ctx, st, prefix+"alpha"); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := batch.ResolveAndIndex(canceled, st, prefix+"beta"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	if row, err := st.GetSession(ctx, prefix+"beta"); err != nil || row.Status != "stopped" {
		t.Fatal("unrequested target changed")
	}
	body := fmt.Sprintf(`{"sessionId":"beta","pid":%d,"status":"blocked"}`, os.Getpid())
	if err := os.WriteFile(filepath.Join(dir, "beta.json"), []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	if err := batch.ResolveAndIndex(ctx, st, prefix+"beta"); err != nil {
		t.Fatal(err)
	}
	if row, err := st.GetSession(ctx, prefix+"beta"); err != nil || row.Status != "running" {
		t.Fatal("fallback scan repeated within batch")
	}
	if err := EnsureSessionIndexed(ctx, st, prefix+"beta"); err != nil {
		t.Fatal(err)
	}
	if row, err := st.GetSession(ctx, prefix+"beta"); err != nil || row.Status != "blocked" {
		t.Fatal("stale descriptor across requests")
	}
}

func TestClaudeFailedInsertKeepsCursor(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	t.Setenv("LAP_HOME", home)
	t.Setenv("LAP_CLAUDE_HOME", home)
	dbPath := filepath.Join(home, "state.db")
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	path := filepath.Join(home, "delta.jsonl")
	const line = `{"sessionId":"delta","type":"user","message":{"role":"user","content":"fixture"}}` + "\n"
	syncFile := func(want int) {
		t.Helper()
		syncClaudeJSONLFile(ctx, st, path, "claude-code", "lap://claude-code/", &SyncReport{})
		rows, err := st.ListTranscriptEvents(ctx, "lap://claude-code/delta")
		if err != nil || len(rows) != want {
			t.Fatalf("events=%d want %d err=%v", len(rows), want, err)
		}
	}
	if err := os.WriteFile(path, []byte(line), 0600); err != nil {
		t.Fatal(err)
	}
	syncFile(1)
	if _, err := db.ExecContext(ctx, "CREATE TRIGGER reject_event BEFORE INSERT ON transcript_events BEGIN SELECT RAISE(ABORT, 'fixture'); END"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(line+line), 0600); err != nil {
		t.Fatal(err)
	}
	const uri = "lap://claude-code/delta"
	var read SessionReadBatch
	if err := read.ResolveAndIndex(ctx, st, uri); err == nil {
		t.Fatal("failed event insert returned stale success")
	}
	syncFile(1)
	if _, err := db.ExecContext(ctx, "DROP TRIGGER reject_event"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "CREATE TRIGGER reject_cursor BEFORE UPDATE ON transcript_sources BEGIN SELECT RAISE(ABORT, 'fixture'); END"); err != nil {
		t.Fatal(err)
	}
	if err := EnsureSessionIndexed(ctx, st, uri); err == nil {
		t.Fatal("failed cursor update returned stale success")
	}
	syncFile(1)
	if _, err := db.ExecContext(ctx, "DROP TRIGGER reject_cursor"); err != nil {
		t.Fatal(err)
	}
	old, err := st.GetTranscriptSource(ctx, "claude-code:jsonl:"+path)
	if err != nil {
		t.Fatal(err)
	}
	syncFile(2)
	if inserted, err := st.CommitTranscriptDelta(ctx, old, old, []*store.TranscriptEvent{{SessionURI: old.SessionURI, Role: "user", Kind: "message"}}); err != nil || inserted != 0 {
		t.Fatalf("stale batch inserted=%d err=%v", inserted, err)
	}
	syncFile(2)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := EnsureSessionIndexed(ctx, st, uri); err != nil {
		t.Fatalf("missing historical source: %v", err)
	}
	if rows, err := st.ListTranscriptEvents(ctx, uri); err != nil || len(rows) != 2 {
		t.Fatalf("lost cached history: got %d events, err=%v", len(rows), err)
	}
}

func TestConcurrentClaudeReadersCommitOnlyUnseenSuffix(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	t.Setenv("LAP_HOME", home)
	st, err := store.Open(ctx, filepath.Join(home, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	const uri = "lap://claude-code/racing"
	if err := st.UpsertSession(ctx, &store.Session{SessionURI: uri, Driver: "claude-code", Status: "stopped", Ownership: "observed"}); err != nil {
		t.Fatal(err)
	}
	src := func(offset string) *store.TranscriptSource {
		return &store.TranscriptSource{SourceID: "claude-code:jsonl:racing", SessionURI: uri, Driver: "claude-code", Locator: "racing", SourceKind: "jsonl", CursorToken: offset}
	}
	event := func(offset int64, kind string) *store.TranscriptEvent {
		return &store.TranscriptEvent{SessionURI: uri, Role: "assistant", Kind: kind, RawFile: "racing", RawOffset: offset, RawLen: 99}
	}
	commit := func(old, next *store.TranscriptSource, want int, events ...*store.TranscriptEvent) {
		t.Helper()
		if n, err := st.CommitTranscriptDelta(ctx, old, next, events); err != nil || n != want {
			t.Fatalf("inserted %d, want %d, err=%v", n, want, err)
		}
	}
	// Race both the first insert and a subsequent append. The longer
	// snapshot's last record expands to two events sharing one byte offset.
	commit(nil, src("100"), 1, event(0, "message"))
	commit(nil, src("200"), 1, event(0, "message"), event(100, "message"))
	commit(src("200"), src("300"), 1, event(200, "message"))
	commit(src("200"), src("400"), 2, event(200, "message"), event(300, "tool_call"), event(300, "error"))
	commit(src("200"), src("300"), 0, event(200, "message"))
	if rows, err := st.ListTranscriptEvents(ctx, uri); err != nil || len(rows) != 5 || rows[3].Kind != "tool_call" || rows[4].Kind != "error" || rows[4].Seq != 5 {
		t.Fatalf("missing or duplicate events, count=%d err=%v", len(rows), err)
	}
	changed := src("500")
	changed.SessionURI = "lap://claude-code/another"
	if _, err := st.CommitTranscriptDelta(ctx, src("200"), changed, nil); err == nil {
		t.Fatal("accepted conflicting source identity")
	}
	if row, err := st.GetTranscriptSource(ctx, src("").SourceID); err != nil || row.CursorToken != "400" {
		t.Fatalf("final cursor mismatch: %v", err)
	}
}
