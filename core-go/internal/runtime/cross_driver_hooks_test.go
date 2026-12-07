package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// TestClaudeHookPreservesMetadataAndUsesTruthfulDeliveredUnacked verifies that:
// 1. HandleHookCheck preserves existing transcriptPath, title, model, desktopSource, PID, and running status.
// 2. HandleHookCheck sets hookAttached=true.
// 3. HandleHookCheck marks messages delivered_at (delivered_unacked) without prematurely faking acked_at (read_acked).
// 4. Re-running HandleHookCheck emits {} so messages are injected exactly once.
func TestClaudeHookPreservesMetadataAndUsesTruthfulDeliveredUnacked(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()

	sid := "claude-preserve-42"
	uri := "lap://claude-code/" + sid
	now := time.Now().UnixMilli()
	transcriptPath := filepath.Join(tmpDir, sid+".jsonl")
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       uri,
		Driver:           "claude-code",
		Ownership:        "observed",
		Cwd:              "/work/original",
		GitBranch:        "feat/audit",
		PID:              4242,
		Status:           "running",
		CapabilitiesJSON: `{"transcriptPath":"` + transcriptPath + `","title":"Audit Session","model":"claude-opus-4","desktopSource":"claude-code-sessions"}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatalf("seed claude session: %v", err)
	}

	mgr := NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(ctx) })
	sent, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://codex/lead-1",
		ToURI:    uri,
		Channel:  "review",
		Body:     "Check hook metadata preservation",
		Delivery: "queue",
	})
	if err != nil {
		t.Fatalf("RouteMessage: %v", err)
	}

	hookIn := `{"session_id":"` + sid + `","cwd":"/work/original","hook_event_name":"PreToolUse"}`
	var out1 bytes.Buffer
	if err := HandleHookCheck(ctx, st, strings.NewReader(hookIn), &out1); err != nil {
		t.Fatalf("HandleHookCheck #1: %v", err)
	}
	var parsed ClaudeHookOutput
	if err := json.Unmarshal(out1.Bytes(), &parsed); err != nil || parsed.HookSpecificOutput == nil {
		t.Fatalf("parse hook output JSON %q: %v", out1.String(), err)
	}
	if !strings.Contains(parsed.HookSpecificOutput.AdditionalContext, "Check hook metadata preservation") ||
		!strings.Contains(parsed.HookSpecificOutput.AdditionalContext, `mode: "ack"`) {
		t.Fatalf("unexpected hook additionalContext: %q", parsed.HookSpecificOutput.AdditionalContext)
	}

	sess, err := st.GetSession(ctx, uri)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if sess.Status != "running" || sess.Ownership != "attached" || sess.PID != 4242 || sess.GitBranch != "feat/audit" {
		t.Fatalf("hook clobbered live session fields: %+v", sess)
	}
	var caps map[string]any
	if err := json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps); err != nil {
		t.Fatalf("unmarshal caps: %v", err)
	}
	if caps["transcriptPath"] != transcriptPath || caps["title"] != "Audit Session" || caps["model"] != "claude-opus-4" || caps["hookAttached"] != true {
		t.Fatalf("hook clobbered capabilities or missed hookAttached: %+v", caps)
	}

	msgs, err := st.ListMessages(ctx, uri, true, sent.MessageID, 1)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("ListMessages: %v %+v", err, msgs)
	}
	if msgs[0].DeliveredAt == nil || msgs[0].AckedAt != nil {
		t.Fatalf("expected delivered_unacked (delivered_at!=nil, acked_at==nil), got %+v", msgs[0])
	}

	var out2 bytes.Buffer
	if err := HandleHookCheck(ctx, st, strings.NewReader(hookIn), &out2); err != nil {
		t.Fatalf("HandleHookCheck #2: %v", err)
	}
	if strings.TrimSpace(out2.String()) != "{}" {
		t.Fatalf("expected one-shot hook delivery ({} on second call), got %q", out2.String())
	}
}

// TestOpenCodeManagedSessionBindsAndResumesNativeSessionID verifies that OpenCodeBackend
// captures sessionID from `opencode run --format json`, binds nativeSessionUri, and passes
// `-s <sessionID>` on managed Turn 2+.
func TestOpenCodeManagedSessionBindsAndResumesNativeSessionID(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()

	argsLog := filepath.Join(tmpDir, "opencode-args.log")
	fakeOC := filepath.Join(tmpDir, "fake-opencode")
	script := `#!/bin/sh
echo "$@" >> "` + argsLog + `"
echo '{"type":"text","sessionID":"ses_oc_99","part":{"text":"turn reply"}}'
`
	if err := os.WriteFile(fakeOC, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(ctx) })
	mgr.RegisterBackend("opencode", OpenCodeBackend{Binary: fakeOC})

	spawned, err := mgr.StartHostedSession(ctx, SpawnRequest{
		Driver: "opencode",
		Role:   "oc-worker",
		Cwd:    tmpDir,
	})
	if err != nil {
		t.Fatalf("StartHostedSession opencode: %v", err)
	}

	if _, err := mgr.SendTurn(ctx, TurnRequest{SessionURI: spawned.SessionURI, Prompt: "First turn"}); err != nil {
		t.Fatalf("Turn 1: %v", err)
	}
	sess, err := st.GetSession(ctx, spawned.SessionURI)
	if err != nil {
		t.Fatal(err)
	}
	sum := store.SummarizeSession(*sess)
	if sum.NativeSessionURI != "lap://opencode/ses_oc_99" {
		t.Fatalf("expected NativeSessionURI lap://opencode/ses_oc_99, got %q", sum.NativeSessionURI)
	}

	if _, err := mgr.SendTurn(ctx, TurnRequest{SessionURI: spawned.SessionURI, Prompt: "Second turn"}); err != nil {
		t.Fatalf("Turn 2: %v", err)
	}
	logged, err := os.ReadFile(argsLog)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(logged)), "\n")
	if len(lines) != 2 || !strings.Contains(lines[1], "-s ses_oc_99") {
		t.Fatalf("expected Turn 2 to resume with -s ses_oc_99, got calls: %q", string(logged))
	}
}
