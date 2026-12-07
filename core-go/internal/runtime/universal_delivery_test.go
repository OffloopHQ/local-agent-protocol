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

// TestUniversalDeliveryNegotiation_CodexAutoIdempotencyAndClaudeStopHook verifies:
//  1. Codex delivery="auto" automatically negotiates `codex queue --resume` (`codex_queue_resume`,
//     wakeupTriggered=true, recipientRead=false) and honestly downgrades to `queued_mailbox`
//     with warning & recoveryHint when resume fails.
//  2. `IdempotencyKey` deduplicates retries without double-pushing or creating duplicate messages.
//  3. Claude Code `Stop` hook continues busy turns (`decision="block"`) on undelivered peer mail
//     and respects `stop_hook_active=true` anti-loop guard.
func TestUniversalDeliveryNegotiation_CodexAutoIdempotencyAndClaudeStopHook(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	// 1. Mock `codex` CLI for deterministic `codex queue --thread ... --resume` testing.
	codexCalls := filepath.Join(tmpDir, "codex-calls.log")
	mockCodex := filepath.Join(tmpDir, "mock-codex.sh")
	script := `#!/bin/sh
echo "CALL" >> "` + codexCalls + `"
if echo "$*" | grep -q "FAIL_RESUME"; then
  echo "Warning: thread could not be resumed on local daemon" >&2
  exit 0
fi
echo "Queued message and resumed thread"
exit 0
`
	if err := os.WriteFile(mockCodex, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAP_CODEX_BIN", mockCodex)

	codexURI := "lap://codex/0199univ-0001-7000-8000-111111111111"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       codexURI,
		Driver:           "codex",
		Ownership:        "attached",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"cli"}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(context.Background()) })

	// 1a. Default delivery="auto" negotiates codex_queue_resume automatically!
	res1, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:        "lap://antigravity/coord-1",
		ToURI:          codexURI,
		Body:           "Please review patch",
		Delivery:       "auto",
		IdempotencyKey: "req-codex-1",
	})
	if err != nil {
		t.Fatalf("RouteMessage(auto->codex): %v", err)
	}
	if res1.DeliveryActual != "codex_queue_resume" || !res1.WakeupTriggered || res1.RecipientRead || res1.Deduplicated {
		t.Fatalf("expected codex_queue_resume wakeupTriggered=true recipientRead=false, got %+v", res1)
	}

	// 1b. Retry with same IdempotencyKey deduplicates without invoking codex queue a second time!
	resDup, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:        "lap://antigravity/coord-1",
		ToURI:          codexURI,
		Body:           "Please review patch",
		Delivery:       "auto",
		IdempotencyKey: "req-codex-1",
	})
	if err != nil {
		t.Fatalf("RouteMessage(retry): %v", err)
	}
	if !resDup.Deduplicated || resDup.MessageID != res1.MessageID {
		t.Fatalf("expected deduplicated retry returning %q, got %+v", res1.MessageID, resDup)
	}
	callsRaw, _ := os.ReadFile(codexCalls)
	if lines := strings.Split(strings.TrimSpace(string(callsRaw)), "\n"); len(lines) != 1 {
		t.Fatalf("expected codex queue called exactly once despite retry, got %d calls:\n%s", len(lines), string(callsRaw))
	}

	// 1c. Honest downgrade when `codex queue --resume` warns that resume failed!
	resWarn, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://antigravity/coord-1",
		ToURI:    codexURI,
		Body:     "FAIL_RESUME test",
		Delivery: "auto",
	})
	if err != nil {
		t.Fatalf("RouteMessage(warn): %v", err)
	}
	if resWarn.DeliveryActual != "queued_mailbox" || resWarn.WakeupTriggered || resWarn.RecipientRead || resWarn.DeliveryWarning == "" || resWarn.RecoveryHint == "" {
		t.Fatalf("expected honest downgrade to queued_mailbox with warning & recoveryHint, got %+v", resWarn)
	}

	// 1d. Explicit delivery="queue" skips codex queue completely.
	resQueue, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://antigravity/coord-1",
		ToURI:    codexURI,
		Body:     "Queue only please",
		Delivery: "queue",
	})
	if err != nil || resQueue.DeliveryActual != "queued_mailbox" || resQueue.WakeupTriggered {
		t.Fatalf("expected explicit queue to skip push, got %+v err=%v", resQueue, err)
	}

	// 2. Claude Code Stop hook busy-turn continuation + stop_hook_active anti-loop guard.
	claudeSID := "claude-stop-continue-1"
	claudeURI := "lap://claude-code/" + claudeSID
	if _, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://codex/lead-1",
		ToURI:    claudeURI,
		Body:     "New review note arrived during turn",
		Delivery: "queue",
	}); err != nil {
		t.Fatal(err)
	}

	var stopOut1 bytes.Buffer
	if err := HandleHookCheckWithEvent(ctx, st, "Stop", strings.NewReader(`{"session_id":"`+claudeSID+`","hook_event_name":"Stop","stop_hook_active":false}`), &stopOut1); err != nil {
		t.Fatalf("Claude Stop hook #1: %v", err)
	}
	var parsedStop ClaudeStopHookOutput
	if err := json.Unmarshal(stopOut1.Bytes(), &parsedStop); err != nil {
		t.Fatalf("unmarshal Claude Stop output %q: %v", stopOut1.String(), err)
	}
	if parsedStop.Decision != "block" || !strings.Contains(parsedStop.Reason, "New review note arrived during turn") {
		t.Fatalf("expected decision='block' with message reason, got %+v", parsedStop)
	}

	// Anti-loop: when stop_hook_active=true, Stop hook MUST emit {} even if more mail is queued!
	if _, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://codex/lead-1",
		ToURI:    claudeURI,
		Body:     "Second mail during active stop hook",
		Delivery: "queue",
	}); err != nil {
		t.Fatal(err)
	}
	var stopOut2 bytes.Buffer
	if err := HandleHookCheckWithEvent(ctx, st, "Stop", strings.NewReader(`{"session_id":"`+claudeSID+`","hook_event_name":"Stop","stop_hook_active":true}`), &stopOut2); err != nil {
		t.Fatalf("Claude Stop hook #2: %v", err)
	}
	if strings.TrimSpace(stopOut2.String()) != "{}" {
		t.Fatalf("expected {} when stop_hook_active=true, got %q", stopOut2.String())
	}
}
