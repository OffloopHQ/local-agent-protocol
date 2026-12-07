package indexer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestClaudeDesktopLiveDescriptorAndNestedSubagentTopology(t *testing.T) {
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

	parentID := "62ffd9b7-99ea-4642-a880-7b9700635d45"
	parentURI := "lap://claude-code/" + parentID
	livePID := os.Getpid()

	// 1. Seed ~/.claude/sessions/<livePID>.json + a sibling 0000-mode .key canary file
	// to prove syncClaudeSessionDescriptors NEVER opens or reads .key files.
	sessionsDir := filepath.Join(claudeHome, "sessions")
	if err := os.MkdirAll(sessionsDir, 0o755); err != nil {
		t.Fatalf("mkdir sessions: %v", err)
	}
	keyPath := filepath.Join(sessionsDir, fmt.Sprintf("%d.deadbeef.key", livePID))
	if err := os.WriteFile(keyPath, []byte("SECRET_KEY_MUST_NEVER_BE_READ"), 0o000); err != nil {
		t.Fatalf("write key canary: %v", err)
	}
	defer os.Chmod(keyPath, 0o600)

	nowMs := time.Now().UnixMilli()
	descJSON := fmt.Sprintf(`{"pid":%d,"sessionId":%q,"cwd":"/tmp/polyx","startedAt":%d,"version":"2.1.335","kind":"interactive","entrypoint":"claude-desktop","hostSessionId":"local_8b2eae61","name":"Architecture review","status":"idle","updatedAt":%d,"statusUpdatedAt":%d}`,
		livePID, parentID, nowMs-5000, nowMs, nowMs)
	if err := os.WriteFile(filepath.Join(sessionsDir, fmt.Sprintf("%d.json", livePID)), []byte(descJSON), 0o644); err != nil {
		t.Fatalf("write descriptor: %v", err)
	}

	// 2. Seed parent JSONL mid-turn (assistant tool_use -> user tool_result -> api-request).
	projDir := filepath.Join(claudeHome, "projects", "-tmp-polyx")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatalf("mkdir projDir: %v", err)
	}
	parentJSONL := filepath.Join(projDir, parentID+".jsonl")
	midTurnLines := fmt.Sprintf(
		`{"type":"user","sessionId":%q,"uuid":"u1","cwd":"/tmp/polyx","message":{"role":"user","content":"Review architecture"}}`+"\n"+
			`{"type":"assistant","sessionId":%q,"uuid":"a1","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","name":"Read","input":{"file_path":"README.md"}}]}}`+"\n"+
			`{"type":"user","sessionId":%q,"uuid":"u2","message":{"role":"user","content":[{"type":"tool_result","content":"ok"}]}}`+"\n"+
			`{"type":"api-request","sessionId":%q}`+"\n",
		parentID, parentID, parentID, parentID,
	)
	if err := os.WriteFile(parentJSONL, []byte(midTurnLines), 0o644); err != nil {
		t.Fatalf("write parent jsonl: %v", err)
	}

	// 3. Seed single-level and multi-level nested subagent JSONLs (carrying parent's sessionId in lines!).
	subDir := filepath.Join(projDir, parentID, "subagents")
	nestedSubDir := filepath.Join(subDir, "agent-sub123", "subagents")
	if err := os.MkdirAll(nestedSubDir, 0o755); err != nil {
		t.Fatalf("mkdir nested subagents: %v", err)
	}
	sub1Path := filepath.Join(subDir, "agent-sub123.jsonl")
	sub1Lines := fmt.Sprintf(
		`{"type":"user","sessionId":%q,"isSidechain":true,"agentName":"Explore","uuid":"su1","cwd":"/tmp/polyx","message":{"role":"user","content":"Inspect files"}}`+"\n"+
			`{"type":"assistant","sessionId":%q,"isSidechain":true,"agentName":"Explore","uuid":"sa1","message":{"role":"assistant","stop_reason":"tool_use","content":[{"type":"tool_use","name":"Grep","input":{"pattern":"foo"}}]}}`+"\n",
		parentID, parentID,
	)
	if err := os.WriteFile(sub1Path, []byte(sub1Lines), 0o644); err != nil {
		t.Fatalf("write sub1 jsonl: %v", err)
	}

	sub2Path := filepath.Join(nestedSubDir, "agent-sub456.jsonl")
	sub2Lines := fmt.Sprintf(
		`{"type":"user","sessionId":%q,"isSidechain":true,"agentName":"Leaf","uuid":"su2","cwd":"/tmp/polyx","message":{"role":"user","content":"Check leaf"}}`+"\n"+
			`{"type":"assistant","sessionId":%q,"isSidechain":true,"agentName":"Leaf","uuid":"sa2","message":{"role":"assistant","stop_reason":"end_turn","content":[{"type":"text","text":"Leaf done"}]}}`+"\n",
		parentID, parentID,
	)
	if err := os.WriteFile(sub2Path, []byte(sub2Lines), 0o644); err != nil {
		t.Fatalf("write sub2 jsonl: %v", err)
	}

	// Run RefreshSession on parent (simulates session_read).
	parentSess, err := RefreshSession(ctx, st, parentURI)
	if err != nil {
		t.Fatalf("RefreshSession parent: %v", err)
	}
	parentSum := store.SummarizeSession(*parentSess)
	if parentSess.Status != "running" || parentSess.Ownership != "attached" || parentSum.Surface != "desktop" || parentSess.PID != livePID {
		t.Fatalf("expected live running desktop parent (pid=%d), got status=%q ownership=%q surface=%q pid=%d caps=%s",
			livePID, parentSess.Status, parentSess.Ownership, parentSum.Surface, parentSess.PID, parentSess.CapabilitiesJSON)
	}

	// Verify parent transcript_events contain ZERO subagent events (no pollution!).
	parentEvents, err := st.ListTranscriptEvents(ctx, parentURI)
	if err != nil {
		t.Fatalf("ListTranscriptEvents parent: %v", err)
	}
	for _, ev := range parentEvents {
		if filepath.Base(ev.RawFile) != parentID+".jsonl" {
			t.Fatalf("parent transcript polluted by subagent file: %s", ev.RawFile)
		}
	}

	// Verify single-level subagent topology, live running state, and isolated transcript events.
	sub1URI := "lap://claude-code/agent-sub123"
	sub1Sess, err := st.GetSession(ctx, sub1URI)
	if err != nil {
		t.Fatalf("GetSession sub1: %v", err)
	}
	sub1Sum := store.SummarizeSession(*sub1Sess)
	if !sub1Sum.IsSubagent || sub1Sum.ParentURI != parentURI {
		t.Fatalf("expected sub1 isSubagent=true parentUri=%q, got isSubagent=%v parentUri=%q", parentURI, sub1Sum.IsSubagent, sub1Sum.ParentURI)
	}
	if sub1Sess.Path != "/root/Explore" {
		t.Fatalf("expected sub1 path=/root/Explore, got %q", sub1Sess.Path)
	}
	if sub1Sess.Status != "running" {
		t.Fatalf("expected mid-turn sub1 status=running, got %q", sub1Sess.Status)
	}
	sub1Events, err := st.ListTranscriptEvents(ctx, sub1URI)
	if err != nil || len(sub1Events) == 0 {
		t.Fatalf("expected sub1 transcript events indexed under %s, got len=%d err=%v", sub1URI, len(sub1Events), err)
	}

	// Verify multi-level nested subagent topology & ResolveClaudeTranscriptPath.
	sub2URI := "lap://claude-code/agent-sub456"
	sub2Sess, err := st.GetSession(ctx, sub2URI)
	if err != nil {
		t.Fatalf("GetSession sub2: %v", err)
	}
	sub2Sum := store.SummarizeSession(*sub2Sess)
	if !sub2Sum.IsSubagent || sub2Sum.ParentURI != sub1URI {
		t.Fatalf("expected sub2 isSubagent=true parentUri=%q, got isSubagent=%v parentUri=%q", sub1URI, sub2Sum.IsSubagent, sub2Sum.ParentURI)
	}
	if sub2Sess.Status != "stopped" {
		t.Fatalf("expected completed sub2 status=stopped, got %q", sub2Sess.Status)
	}
	if gotPath := ResolveClaudeTranscriptPath("claude-code", sub2URI); gotPath != sub2Path {
		t.Fatalf("ResolveClaudeTranscriptPath(sub2) = %q, want %q", gotPath, sub2Path)
	}

	// Append end_turn + stop_hook_summary to parent JSONL while PID stays alive -> status must transition to idle!
	endLines := fmt.Sprintf(
		`{"type":"assistant","sessionId":%q,"uuid":"a2","message":{"role":"assistant","stop_reason":"end_turn","content":[{"type":"text","text":"All reviewed."}]}}`+"\n"+
			`{"type":"system","subtype":"stop_hook_summary","sessionId":%q}`+"\n",
		parentID, parentID,
	)
	f, err := os.OpenFile(parentJSONL, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open parent jsonl for append: %v", err)
	}
	_, _ = f.WriteString(endLines)
	_ = f.Close()

	parentAfter, err := RefreshSession(ctx, st, parentURI)
	if err != nil {
		t.Fatalf("RefreshSession parent after end_turn: %v", err)
	}
	if parentAfter.Status != "idle" || parentAfter.Ownership != "attached" {
		t.Fatalf("expected live Desktop parent to transition to idle (attached), got status=%q ownership=%q", parentAfter.Status, parentAfter.Ownership)
	}
}
