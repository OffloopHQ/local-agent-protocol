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

func TestRefreshClaudeTargetsOnlyTheRequestedSession(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	for _, k := range []string{"HOME", "LAP_HOME", "LAP_CLAUDE_HOME", "LAP_CLAUDE_APPSUPPORT"} {
		t.Setenv(k, home)
	}
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	st, err := store.Open(ctx, filepath.Join(home, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	write := func(path, text string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	pid := os.Getpid()
	desc := filepath.Join(home, "sessions", fmt.Sprintf("%d.json", pid))
	write(desc, fmt.Sprintf(`{"sessionId":"target","pid":%d,"status":"running"}`, pid))
	write(filepath.Join(home, "sessions", "sibling.json"), fmt.Sprintf(`{"sessionId":"sibling","pid":%d,"status":"running"}`, pid))
	const prefix = "lap://claude-code/"
	for _, drv := range []string{"claude-code", "claude-cowork"} {
		uri := "lap://" + drv + "/target"
		path := filepath.Join(home, "projects", "project", "target.jsonl")
		if drv == "claude-cowork" {
			path = filepath.Join(home, "local-agent-mode-sessions", "project", "target.jsonl")
		}
		write(path, `{"sessionId":"target","type":"user","message":{"role":"user","content":"hello"}}`)
		if err := st.UpsertSession(ctx, &store.Session{SessionURI: uri, Driver: drv, Ownership: "observed", Status: "stopped"}); err != nil {
			t.Fatal(err)
		}
		s, err := RefreshSession(ctx, st, uri)
		if err != nil {
			t.Fatal(err)
		}
		if stringFromMap(parseCapsMap(s.CapabilitiesJSON), "transcriptPath") != path {
			t.Fatal("resolved wrong transcript")
		}
		if drv == "claude-code" && (s.Ownership != "attached" || s.PID != pid || s.Status != "running") {
			t.Fatal("missing live target")
		}
		if drv == "claude-cowork" && (s.Ownership != "observed" || s.PID != 0) {
			t.Fatal("Cowork used a Code descriptor")
		}
		if _, err := st.GetSession(ctx, prefix+"sibling"); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("unrelated descriptor was refreshed: %v", err)
		}
		// A clean parent with an indexed transcript must be readable while
		// another client owns SQLite's WAL write lock.
		db, err := sql.Open("sqlite", st.DBPath())
		if err != nil {
			t.Fatal(err)
		}
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
			t.Fatal(err)
		}
		bound, cancel := context.WithTimeout(ctx, 2*time.Second)
		cached, readErr := RefreshSession(bound, st, uri)
		cancel()
		_, rollbackErr := conn.ExecContext(ctx, "ROLLBACK")
		conn.Close()
		db.Close()
		if rollbackErr != nil {
			t.Fatal(rollbackErr)
		}
		if readErr != nil || cached == nil || cached.Status != s.Status {
			t.Fatalf("%s cached refresh required writer: %v", drv, readErr)
		}
	}
	write(desc, fmt.Sprintf(`{"sessionId":"another","pid":%d,"status":"running"}`, pid))
	stale, err := RefreshSession(ctx, st, prefix+"target")
	if err != nil || stale.PID != 0 || stale.Ownership != "observed" {
		t.Fatalf("reused PID not demoted: %v", err)
	}
}

func TestRefreshClaudeRepairsMissingSubagentFiles(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	for _, k := range []string{"HOME", "LAP_HOME", "LAP_CLAUDE_HOME", "LAP_CLAUDE_APPSUPPORT"} {
		t.Setenv(k, home)
	}
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	st, err := store.Open(ctx, filepath.Join(home, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	const parent = "lap://claude-code/parent"
	transcript := filepath.Join(home, "parent.jsonl")
	if err := os.WriteFile(transcript, []byte("{\"sessionId\":\"parent\",\"type\":\"user\",\"text\":\"hello\"}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertSession(ctx, &store.Session{SessionURI: parent, Driver: "claude-code", Ownership: "observed", Status: "stopped", CapabilitiesJSON: fmt.Sprintf(`{"transcriptPath":%q}`, transcript)}); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(home, "parent", "subagents", "missing.jsonl")
	if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{SourceID: "old", SessionURI: parent, Driver: "claude-code", SourceKind: "jsonl", Locator: missing, CursorToken: "42", MtimeMs: 123}); err != nil {
		t.Fatal(err)
	}
	if err := st.InsertTranscriptEvent(ctx, &store.TranscriptEvent{SessionURI: parent, Seq: 1, Role: "assistant", Kind: "message", TextSnippet: "old", RawFile: missing}); err != nil {
		t.Fatal(err)
	}
	if _, err := RefreshSession(ctx, st, parent); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetTranscriptSource(ctx, "old"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("old cursor: %v", err)
	}
	events, err := st.ListTranscriptEvents(ctx, parent)
	if err != nil || len(events) != 1 || events[0].RawFile != transcript {
		t.Fatalf("unrepaired parent: %d, %v", len(events), err)
	}
}
