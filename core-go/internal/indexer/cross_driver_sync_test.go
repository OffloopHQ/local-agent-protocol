package indexer

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// TestClaudeMultiSourceSyncPreservesTranscriptHookAndLiveState verifies that passive
// Claude Project JSONL and Claude Desktop metadata syncs merge capabilities via json_patch
// without wiping transcriptPath/hookAttached or demoting a live attached/running session.
func TestClaudeMultiSourceSyncPreservesTranscriptHookAndLiveState(t *testing.T) {
	_, claudeHome, claudeApp, _, st := setupIsolatedEnv(t)
	ctx := context.Background()

	sid := "claude-multi-source-1"
	uri := "lap://claude-code/" + sid

	// Pre-seed a live hook-attached Claude session (as created by `claude agents` or `hook-check`)
	// using a real live PID so lazy PID liveness checks treat it as alive.
	livePID := os.Getpid()
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       uri,
		Driver:           "claude-code",
		Ownership:        "attached",
		Status:           "running",
		PID:              livePID,
		CapabilitiesJSON: `{"hookAttached":true,"lifecycleState":"running","statusSource":"claude_live_probe"}`,
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	// Create BOTH a Claude Code project JSONL and a Claude Desktop metadata JSON for the same session.
	projDir := filepath.Join(claudeHome, "projects", "work-repo")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}
	jsonlPath := filepath.Join(projDir, sid+".jsonl")
	if err := os.WriteFile(jsonlPath, []byte(
		`{"type":"user","uuid":"u1","sessionId":"`+sid+`","cwd":"/work/repo","gitBranch":"main","message":{"role":"user","content":"Audit Claude sync"}}`+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}

	deskDir := filepath.Join(claudeApp, "claude-code-sessions", "org-1")
	if err := os.MkdirAll(deskDir, 0o755); err != nil {
		t.Fatal(err)
	}
	deskPath := filepath.Join(deskDir, "local_"+sid+".json")
	if err := os.WriteFile(deskPath, []byte(`{
		"cliSessionId": "`+sid+`",
		"title": "Desktop Sync Audit",
		"model": "claude-opus-4",
		"cwd": "/work/repo"
	}`), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := SyncAll(ctx, st, SyncOptions{}); err != nil {
		t.Fatalf("SyncAll: %v", err)
	}

	sess, err := st.GetSession(ctx, uri)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if sess.Ownership != "attached" || sess.Status != "running" || sess.PID != livePID {
		t.Fatalf("passive Claude scans demoted live attached session: ownership=%q status=%q pid=%d", sess.Ownership, sess.Status, sess.PID)
	}
	caps := mustParseCaps(t, sess.CapabilitiesJSON)
	if caps["transcriptPath"] != jsonlPath {
		t.Fatalf("desktop metadata wiped transcriptPath: got %v want %q", caps["transcriptPath"], jsonlPath)
	}
	if caps["hookAttached"] != true {
		t.Fatalf("sync wiped hookAttached: got %v", caps["hookAttached"])
	}
	if caps["title"] != "Desktop Sync Audit" || caps["desktopSource"] != "claude-code-sessions" {
		t.Fatalf("desktop metadata was not merged into capabilities: %+v", caps)
	}
	if caps["statusSource"] != "claude_live_probe" || caps["lifecycleState"] != "running" {
		t.Fatalf("passive scan overwrote live lifecycle metadata: %+v", caps)
	}
}

// TestCodexRolloutTailHandlesAbortedErrorAndExecEvents verifies rollout tail parity with parseCodexRollout.
func TestCodexRolloutTailHandlesAbortedErrorAndExecEvents(t *testing.T) {
	tmp := t.TempDir()
	cases := []struct {
		name      string
		line      string
		wantState string
		wantOK    bool
	}{
		{
			name:      "task_aborted",
			line:      `{"timestamp":"2026-12-07T09:00:00Z","type":"event_msg","payload":{"type":"task_aborted"}}`,
			wantState: "idle",
			wantOK:    true,
		},
		{
			name:      "error",
			line:      `{"timestamp":"2026-12-07T09:00:00Z","type":"event_msg","payload":{"type":"error","message":"boom"}}`,
			wantState: "idle",
			wantOK:    true,
		},
		{
			name:      "exec_command_begin",
			line:      `{"timestamp":"2026-12-07T09:00:00Z","type":"event_msg","payload":{"type":"exec_command_begin","command":["go","test"]}}`,
			wantState: "running",
			wantOK:    true,
		},
		{
			name:      "mcp_tool_call_begin",
			line:      `{"timestamp":"2026-12-07T09:00:00Z","type":"event_msg","payload":{"type":"mcp_tool_call_begin","name":"agent_wait"}}`,
			wantState: "running",
			wantOK:    true,
		},
	}

	for _, tc := range cases {
		p := filepath.Join(tmp, tc.name+".jsonl")
		if err := os.WriteFile(p, []byte(tc.line+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		gotState, gotOK := inspectCodexRolloutTail(p)
		if gotState != tc.wantState || gotOK != tc.wantOK {
			t.Fatalf("%s: got (%q, %v), want (%q, %v)", tc.name, gotState, gotOK, tc.wantState, tc.wantOK)
		}
	}
}
