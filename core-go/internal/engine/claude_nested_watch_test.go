package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestClaudeDesktopParentQuiescenceWaitsForActiveNestedSubagent(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	claudeHome := filepath.Join(tmp, ".claude")
	t.Setenv("HOME", tmp)
	t.Setenv("CODEX_HOME", filepath.Join(tmp, ".codex"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, ".gemini"))
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "app-support"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	parentID := "77a0c1e2-1111-4444-8888-aaaaaaaaaaaa"
	parentURI := "lap://claude-code/" + parentID
	livePID := os.Getpid()
	nowMs := time.Now().UnixMilli()

	sessionsDir := filepath.Join(claudeHome, "sessions")
	if err := os.MkdirAll(sessionsDir, 0o755); err != nil {
		t.Fatalf("mkdir sessions: %v", err)
	}
	descJSON := fmt.Sprintf(`{"pid":%d,"sessionId":%q,"cwd":"/tmp/repo","startedAt":%d,"entrypoint":"claude-desktop","status":"idle","updatedAt":%d}`,
		livePID, parentID, nowMs-2000, nowMs)
	if err := os.WriteFile(filepath.Join(sessionsDir, fmt.Sprintf("%d.json", livePID)), []byte(descJSON), 0o644); err != nil {
		t.Fatalf("write descriptor: %v", err)
	}

	projDir := filepath.Join(claudeHome, "projects", "-tmp-repo")
	subDir := filepath.Join(projDir, parentID, "subagents")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatalf("mkdir subagents: %v", err)
	}

	// Parent finished its text turn, but nested subagent is still mid-turn!
	parentJSONL := filepath.Join(projDir, parentID+".jsonl")
	parentLines := fmt.Sprintf(
		`{"type":"user","sessionId":%q,"uuid":"u1","cwd":"/tmp/repo","message":{"role":"user","content":"Run subagent"}}`+"\n"+
			`{"type":"assistant","sessionId":%q,"uuid":"a1","message":{"role":"assistant","stop_reason":"end_turn","content":[{"type":"text","text":"Spawned worker."}]}}`+"\n",
		parentID, parentID,
	)
	if err := os.WriteFile(parentJSONL, []byte(parentLines), 0o644); err != nil {
		t.Fatalf("write parent jsonl: %v", err)
	}

	subPath := filepath.Join(subDir, "agent-child999.jsonl")
	subLines := fmt.Sprintf(
		`{"type":"user","sessionId":%q,"isSidechain":true,"agentName":"Worker","uuid":"su1","cwd":"/tmp/repo","message":{"role":"user","content":"Do work"}}`+"\n"+
			`{"type":"api-request","sessionId":%q,"isSidechain":true}`+"\n",
		parentID, parentID,
	)
	if err := os.WriteFile(subPath, []byte(subLines), 0o644); err != nil {
		t.Fatalf("write sub jsonl: %v", err)
	}

	// Probe parent: must see active child and report WorkPending=true, EndReason=awaiting_subagents!
	snap, err := ProbeSessionTurnState(ctx, st, mgr, parentURI)
	if err != nil {
		t.Fatalf("ProbeSessionTurnState: %v", err)
	}
	if !snap.WorkPending || snap.EndReason != "awaiting_subagents" || len(snap.ActiveChildren) != 1 || snap.ActiveChildren[0] != "lap://claude-code/agent-child999" {
		t.Fatalf("expected workPending=true endReason=awaiting_subagents activeChildren=[agent-child999], got workPending=%v endReason=%q children=%v",
			snap.WorkPending, snap.EndReason, snap.ActiveChildren)
	}

	// Finish the subagent asynchronously and verify WaitForCompletion(waitUntil="quiescent") resolves!
	go func() {
		time.Sleep(150 * time.Millisecond)
		f, oErr := os.OpenFile(subPath, os.O_APPEND|os.O_WRONLY, 0o644)
		if oErr == nil {
			_, _ = f.WriteString(fmt.Sprintf(
				`{"type":"assistant","sessionId":%q,"isSidechain":true,"uuid":"sa1","message":{"role":"assistant","stop_reason":"end_turn","content":[{"type":"text","text":"Worker complete"}]}}`+"\n"+
					`{"type":"system","subtype":"stop_hook_summary","sessionId":%q,"isSidechain":true}`+"\n",
				parentID, parentID,
			))
			_ = f.Close()
		}
	}()

	res, err := WaitForCompletion(ctx, st, mgr, WatchOptions{
		SessionURI:   parentURI,
		TurnScope:    "current",
		WaitUntil:    "quiescent",
		Timeout:      3 * time.Second,
		PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("WaitForCompletion: %v", err)
	}
	if res.TimedOut || res.WorkPending {
		t.Fatalf("expected quiescent completion after subagent finished, got timedOut=%v workPending=%v status=%q",
			res.TimedOut, res.WorkPending, res.TurnStatus)
	}
}
