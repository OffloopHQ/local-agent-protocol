package mcpserver

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestMCPAgentWait_ExternalObservedCompletionAndZeroURICallerPushback(t *testing.T) {
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()
	tmp := t.TempDir()

	// Isolate home directories so SyncAll inside InferCallerSessionURI never scans the real workstation.
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-app"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("CLAUDE_SESSION_ID", "")
	t.Setenv("CODEX_THREAD_ID", "")
	t.Setenv("LAP_CALLER_SESSION_URI", "")

	// 1. Create a mock `codex` binary in PATH to capture `codex queue --thread ... --resume`.
	mockBinDir := filepath.Join(tmp, "bin")
	if err := os.MkdirAll(mockBinDir, 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	codexLog := filepath.Join(tmp, "codex-queue.log")
	mockCodex := filepath.Join(mockBinDir, "codex")
	script := "#!/bin/sh\necho \"$*\" >> \"" + codexLog + "\"\nexit 0\n"
	if err := os.WriteFile(mockCodex, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock codex: %v", err)
	}
	t.Setenv("PATH", mockBinDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	// 2. Seed two concurrent Codex sessions (simulating multiplexed Codex Desktop app-server).
	// Only callerA's rollout JSONL contains the live `agent_wait` tool call targeting targetURI.
	now := time.Now().UnixMilli()
	targetURI := "lap://antigravity/target-ext-9999"
	callerA := "lap://codex/thr-caller-a"
	callerB := "lap://codex/thr-caller-b"

	rolloutA := filepath.Join(tmp, "rollout-a.jsonl")
	rolloutB := filepath.Join(tmp, "rollout-b.jsonl")
	_ = os.WriteFile(rolloutA, []byte(`{"type":"function_call","name":"mcp__lap__agent_wait","arguments":"{\"sessionUri\":\"target-ext-9999\",\"notifyOnComplete\":true}"}`+"\n"), 0o600)
	_ = os.WriteFile(rolloutB, []byte(`{"type":"function_call","name":"mcp__lap__agents_list","arguments":"{}"}`+"\n"), 0o600)

	// Target external Antigravity session with an active transcript.jsonl.
	targetTranscript := filepath.Join(tmp, "target-transcript.jsonl")
	_ = os.WriteFile(targetTranscript, []byte(`{"type":"USER_INPUT","step_index":1,"content":"Run full build"}`+"\n"), 0o600)

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       callerA,
			Driver:           "codex",
			Ownership:        "attached",
			Status:           "running",
			CapabilitiesJSON: `{"title":"Caller A","rolloutPath":` + jsonString(rolloutA) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI:       callerB,
			Driver:           "codex",
			Ownership:        "attached",
			Status:           "running",
			CapabilitiesJSON: `{"title":"Caller B","rolloutPath":` + jsonString(rolloutB) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI:       targetURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "running",
			CapabilitiesJSON: `{"surface":"app","title":"Watched Build","transcriptPath":` + jsonString(targetTranscript) + `}`,
			UpdatedAt:        now,
		},
	}); err != nil {
		t.Fatalf("seed sessions: %v", err)
	}

	// 3. Call agent_wait with notifyOnComplete=true and NO notifySessionUri!
	// Short timeoutMs=120 so it transitions into background watch.
	waitRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_wait",
		Arguments: map[string]any{
			"sessionUri":       "target-ext-9999",
			"timeoutMs":        120,
			"notifyOnComplete": true,
			"format":           "json",
		},
	})
	if err != nil || waitRes.IsError {
		t.Fatalf("agent_wait(notifyOnComplete=true) failed: err=%v text=%s", err, firstText(t, waitRes))
	}

	var wOut struct {
		TimedOut           bool   `json:"timedOut"`
		WatchingBackground bool   `json:"watchingInBackground"`
		SubscriptionID     string `json:"subscriptionId"`
		Continuous         bool   `json:"continuous"`
		NotifySessionURI   string `json:"notifySessionUri"`
		NotifyDelivery     string `json:"notifyDelivery"`
	}
	if err := json.Unmarshal([]byte(firstText(t, waitRes)), &wOut); err != nil {
		t.Fatalf("unmarshal wait result: %v", err)
	}
	if wOut.SubscriptionID != "" {
		t.Cleanup(func() {
			_, _ = st.CancelSubscription(context.Background(), wOut.SubscriptionID)
		})
	}
	if !wOut.TimedOut || !wOut.WatchingBackground || wOut.SubscriptionID == "" || !wOut.Continuous {
		t.Fatalf("expected timedOut=true, watchingInBackground=true, subscriptionId, continuous=true, got %+v", wOut)
	}
	if wOut.NotifySessionURI != callerA {
		t.Fatalf("expected zero-URI auto-inference to pick %q, got %q", callerA, wOut.NotifySessionURI)
	}
	if wOut.NotifyDelivery != "codex_queue_resume" {
		t.Fatalf("expected codex_queue_resume channel, got %q", wOut.NotifyDelivery)
	}

	// 4. Simulate the external Antigravity session completing its turn:
	// append a terminal PLANNER_RESPONSE (no tool_calls) and backdate mtime by 5s so quiet>3s triggers idle.
	f, err := os.OpenFile(targetTranscript, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open transcript: %v", err)
	}
	_, _ = f.WriteString(`{"type":"PLANNER_RESPONSE","step_index":2,"content":"Build succeeded with 0 warnings."}` + "\n")
	_ = f.Close()
	past := time.Now().Add(-5 * time.Second)
	_ = os.Chtimes(targetTranscript, past, past)

	// 5. Wait up to 3s for the background watcher to detect completion and invoke `codex queue --thread thr-caller-a --resume`.
	deadline := time.Now().Add(3 * time.Second)
	var logContent string
	for time.Now().Before(deadline) {
		if b, rErr := os.ReadFile(codexLog); rErr == nil && len(b) > 0 {
			logContent = string(b)
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !strings.Contains(logContent, "queue --thread thr-caller-a") || !strings.Contains(logContent, "--resume") || !strings.Contains(logContent, "Build succeeded with 0 warnings.") {
		t.Fatalf("expected background watcher to invoke codex queue --resume with completion output, got log=%q", logContent)
	}

	// Verify the notification was also recorded in SQLite messages with delivered_at set.
	// Wait briefly because the mock codex script writes codexLog just before SendMessageIdempotent commits.
	var msgs []store.Message
	msgDeadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(msgDeadline) {
		msgs, err = st.ListMessages(ctx, callerA, true, "", 10)
		if err == nil && len(msgs) > 0 && msgs[0].DeliveredAt != nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err != nil || len(msgs) == 0 || msgs[0].DeliveredAt == nil {
		t.Fatalf("expected delivered watch message in SQLite for %s, got msgs=%+v err=%v", callerA, msgs, err)
	}
}

func jsonString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
