package indexer

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// TestClaudeIncrementalSyncNeverPrunesStaleParentDirs verifies the regression fix for
// walkFilesWithMtimePruned: on POSIX/APFS, updating an existing JSONL file or creating
// a file inside a 2-level directory (<org>/<acct>/local_2.json or <slug>/<sid>/subagents/agent-2.jsonl)
// does NOT update ancestor directory mtime. Incremental SyncAll must still discover all of them.
func TestClaudeIncrementalSyncNeverPrunesStaleParentDirs(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	claudeHome := filepath.Join(tmp, "claude-home")
	claudeApp := filepath.Join(tmp, "claude-app")
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "empty-codex"))
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("LAP_CLAUDE_APPSUPPORT", claudeApp)
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "empty-gemini"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "empty-opencode"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "empty-agy"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", filepath.Join(tmp, "empty-grokbot"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")

	st, err := store.Open(ctx, filepath.Join(tmp, "lap", "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Seed initial Desktop Code Tab session (depth 2: org/acct/local_1.json) and Project JSONL + subagent.
	orgDir := filepath.Join(claudeApp, "claude-code-sessions", "org-1")
	acctDir := filepath.Join(orgDir, "acct-1")
	if err := os.MkdirAll(acctDir, 0o755); err != nil {
		t.Fatal(err)
	}
	sess1JSON := `{"cliSessionId":"desk-sess-1","title":"Initial Desktop Session","cwd":"/repo/demo","lastActivityAt":1796000000000}`
	if err := os.WriteFile(filepath.Join(acctDir, "local_1.json"), []byte(sess1JSON), 0o644); err != nil {
		t.Fatal(err)
	}

	projDir := filepath.Join(claudeHome, "projects", "-repo-demo")
	subDir := filepath.Join(projDir, "desk-sess-1", "subagents")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	projFile := filepath.Join(projDir, "desk-sess-1.jsonl")
	line1 := `{"type":"user","sessionId":"desk-sess-1","cwd":"/repo/demo","message":{"role":"user","content":"turn one"}}` + "\n"
	if err := os.WriteFile(projFile, []byte(line1), 0o644); err != nil {
		t.Fatal(err)
	}

	// First sync establishes watermarks.
	if _, err := SyncAll(ctx, st, SyncOptions{}); err != nil {
		t.Fatalf("initial SyncAll: %v", err)
	}
	if _, err := st.GetSession(ctx, "lap://claude-code/desk-sess-1"); err != nil {
		t.Fatalf("expected desk-sess-1 after initial sync: %v", err)
	}

	// Simulate POSIX/APFS stale ancestor directory mtimes:
	// 1. Add a brand new Desktop session local_2.json inside org-1/acct-1/
	// 2. Append a new turn to desk-sess-1.jsonl
	// 3. Add a brand new subagent JSONL inside projects/-repo-demo/desk-sess-1/subagents/
	// 4. Backdate org-1, acct-1, and -repo-demo directory mtimes by 2 hours (older than watermark).
	future := time.Now().Add(5 * time.Second)
	sess2Path := filepath.Join(acctDir, "local_2.json")
	sess2JSON := `{"cliSessionId":"desk-sess-2","title":"Brand New Desktop Session","cwd":"/repo/demo","lastActivityAt":1796900000000}`
	if err := os.WriteFile(sess2Path, []byte(sess2JSON), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(sess2Path, future, future)

	f, err := os.OpenFile(projFile, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"type":"assistant","sessionId":"desk-sess-1","message":{"role":"assistant","content":"turn two reply"}}` + "\n")
	_ = f.Close()
	_ = os.Chtimes(projFile, future, future)

	sub2Path := filepath.Join(subDir, "agent-sub2.jsonl")
	sub2Line := `{"type":"user","sessionId":"desk-sess-1","isSidechain":true,"agentName":"worker2","message":{"role":"user","content":"subagent task"}}` + "\n"
	if err := os.WriteFile(sub2Path, []byte(sub2Line), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(sub2Path, future, future)

	oldTime := time.Now().Add(-2 * time.Hour)
	_ = os.Chtimes(orgDir, oldTime, oldTime)
	_ = os.Chtimes(acctDir, oldTime, oldTime)
	_ = os.Chtimes(projDir, oldTime, oldTime)

	// Warm incremental sync (FullScan=false) MUST discover all 3 updates despite stale parent dir mtimes!
	if _, err := SyncAll(ctx, st, SyncOptions{FullScan: false}); err != nil {
		t.Fatalf("incremental SyncAll: %v", err)
	}

	if s2, err := st.GetSession(ctx, "lap://claude-code/desk-sess-2"); err != nil || s2 == nil {
		t.Fatalf("expected new Claude Desktop session desk-sess-2 to be discovered despite stale org dir mtime: %v", err)
	}
	if sub2, err := st.GetSession(ctx, "lap://claude-code/agent-sub2"); err != nil || sub2 == nil {
		t.Fatalf("expected new subagent agent-sub2 to be discovered despite stale project dir mtime: %v", err)
	}
	evs, err := st.ListTranscriptEvents(ctx, "lap://claude-code/desk-sess-1")
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(evs) < 2 {
		t.Fatalf("expected appended turn-2 event to be indexed despite stale project dir mtime, got %d events", len(evs))
	}
}
