package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/osc7501"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func setupTestEnv(t *testing.T) (*store.Store, string) {
	t.Helper()
	// Use a short runtime dir under /tmp to stay well within macOS 104-byte Unix socket path limit.
	tmpDir := t.TempDir()
	sockDir, err := os.MkdirTemp("", "lap-rt-")
	if err != nil {
		t.Fatalf("mkdirtemp sockDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	t.Setenv("XDG_RUNTIME_DIR", sockDir)
	t.Setenv("LAP_HOME", tmpDir)

	st, err := store.Open(context.Background(), filepath.Join(tmpDir, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, tmpDir
}

func TestPeerHostMidTurnSteerAndStaleRejectOverUDS(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()

	sess := &store.Session{
		SessionURI: "lap://mock/steer-uds-1",
		Driver:     "mock",
		Cwd:        tmpDir,
		Status:     "starting",
	}
	host, err := NewPeerHost(ctx, st, sess, MockBackend{}, true)
	if err != nil {
		t.Fatalf("NewPeerHost: %v", err)
	}
	var oscBuf bytes.Buffer
	host.SetStderr(&oscBuf)
	t.Cleanup(func() { _ = host.Stop(ctx) })

	// Start a 350ms turn over real Unix Domain Socket.
	type turnOut struct {
		res TurnResult
		err error
	}
	turnCh := make(chan turnOut, 1)
	go func() {
		raw, err := rpc.CallUnix(ctx, host.SocketPath(), "turn.send", TurnRequest{
			SessionURI: sess.SessionURI,
			Prompt:     "begin work [sleep:350ms]",
		})
		if err != nil {
			turnCh <- turnOut{err: err}
			return
		}
		var tr TurnResult
		if err := json.Unmarshal(raw, &tr); err != nil {
			turnCh <- turnOut{err: err}
			return
		}
		turnCh <- turnOut{res: tr}
	}()

	// Poll status.get over UDS until activeTurnId is populated.
	var activeTurnID string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		raw, err := rpc.CallUnix(ctx, host.SocketPath(), "status.get", nil)
		if err == nil {
			var status map[string]any
			if json.Unmarshal(raw, &status) == nil {
				if id, _ := status["activeTurnId"].(string); id != "" {
					activeTurnID = id
					break
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if activeTurnID == "" {
		t.Fatalf("timed out waiting for activeTurnId on peer socket")
	}

	// Send mid-turn steer over UDS with matching expectedTurnId.
	steerRaw, err := rpc.CallUnix(ctx, host.SocketPath(), "turn.steer", SteerRequest{
		SessionURI:     sess.SessionURI,
		ExpectedTurnID: activeTurnID,
		Message:        "pivot to sqlite",
		Strategy:       "in_turn",
	})
	if err != nil {
		t.Fatalf("turn.steer mid-turn failed: %v", err)
	}
	var receipt SteerReceipt
	if err := json.Unmarshal(steerRaw, &receipt); err != nil {
		t.Fatalf("unmarshal steer receipt: %v", err)
	}
	if receipt.DeliveryStatus != "accepted_in_turn" || receipt.EffectiveStrategy != "inject" {
		t.Fatalf("expected accepted_in_turn/inject, got %+v", receipt)
	}
	if receipt.TurnID != activeTurnID {
		t.Fatalf("expected turnId %q, got %q", activeTurnID, receipt.TurnID)
	}

	// Wait for the turn to complete and verify steered message is reflected in output.
	out := <-turnCh
	if out.err != nil {
		t.Fatalf("turn.send failed: %v", out.err)
	}
	if out.res.TurnID != activeTurnID {
		t.Fatalf("expected turn result ID %q, got %q", activeTurnID, out.res.TurnID)
	}
	if !strings.Contains(out.res.Output, "[steered:pivot to sqlite]") {
		t.Fatalf("expected output to contain [steered:pivot to sqlite], got %q", out.res.Output)
	}

	// After turn finishes, steering with stale expectedTurnId must return rejected_turn_ended.
	staleRaw, err := rpc.CallUnix(ctx, host.SocketPath(), "turn.steer", SteerRequest{
		SessionURI:     sess.SessionURI,
		ExpectedTurnID: activeTurnID,
		Message:        "too late",
		Strategy:       "in_turn",
	})
	if err != nil {
		t.Fatalf("turn.steer stale call failed: %v", err)
	}
	var staleReceipt SteerReceipt
	if err := json.Unmarshal(staleRaw, &staleReceipt); err != nil {
		t.Fatalf("unmarshal stale receipt: %v", err)
	}
	if staleReceipt.DeliveryStatus != "rejected_turn_ended" {
		t.Fatalf("expected rejected_turn_ended, got %+v", staleReceipt)
	}

	// Verify OSC 7501 records were emitted during the turn lifecycle.
	records := osc7501.ExtractAll(oscBuf.String())
	if len(records) < 2 {
		t.Fatalf("expected at least 2 OSC 7501 status records (working, idle), got %d", len(records))
	}
}

func TestRouteMessageLiveUDSAndHookMailboxBridge(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()

	// Host a peer on manager A, then route a message from a separate manager B sharing state.db
	// so delivery genuinely traverses the Peer Unix Domain Socket.
	hostMgr := NewManager(st)
	t.Cleanup(func() { hostMgr.CloseAll(ctx) })

	spawned, err := hostMgr.StartHostedSession(ctx, SpawnRequest{
		Driver: "mock",
		Role:   "worker",
		Cwd:    tmpDir,
	})
	if err != nil {
		t.Fatalf("StartHostedSession: %v", err)
	}

	callerMgr := NewManager(st)
	liveRes, err := callerMgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://codex/lead",
		ToURI:    spawned.SessionURI,
		Channel:  "review",
		Body:     "please verify migration",
		Delivery: "push",
	})
	if err != nil {
		t.Fatalf("RouteMessage live UDS failed: %v", err)
	}
	if liveRes.DeliveryActual != "pushed_live" {
		t.Fatalf("expected pushed_live over UDS, got %+v", liveRes)
	}

	// Route a message to an unhosted Claude Code session -> must queue in SQLite mailbox.
	claudeURI := "lap://claude-code/sess-hook-42"
	queuedRes, err := callerMgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI: "lap://codex/lead",
		ToURI:   claudeURI,
		Channel: "handoff",
		Body:    "check failing unit test",
	})
	if err != nil {
		t.Fatalf("RouteMessage mailbox failed: %v", err)
	}
	if queuedRes.DeliveryActual != "queued_mailbox" {
		t.Fatalf("expected queued_mailbox, got %+v", queuedRes)
	}

	// Run HandleHookCheck to deliver & ack the queued message in Claude hook JSON format.
	hookIn := `{"session_id":"sess-hook-42","cwd":"/tmp/work","hook_event_name":"UserPromptSubmit"}`
	var hookOut bytes.Buffer
	if err := HandleHookCheck(ctx, st, strings.NewReader(hookIn), &hookOut); err != nil {
		t.Fatalf("HandleHookCheck first call: %v", err)
	}

	var parsed ClaudeHookOutput
	if err := json.Unmarshal(hookOut.Bytes(), &parsed); err != nil {
		t.Fatalf("parse hook output JSON %q: %v", hookOut.String(), err)
	}
	if parsed.HookSpecificOutput == nil {
		t.Fatalf("expected hookSpecificOutput, got %q", hookOut.String())
	}
	if parsed.HookSpecificOutput.HookEventName != "UserPromptSubmit" {
		t.Fatalf("unexpected hookEventName %q", parsed.HookSpecificOutput.HookEventName)
	}
	if !strings.Contains(parsed.HookSpecificOutput.AdditionalContext, "[LAP Peer Messages]") ||
		!strings.Contains(parsed.HookSpecificOutput.AdditionalContext, "check failing unit test") {
		t.Fatalf("unexpected additionalContext: %q", parsed.HookSpecificOutput.AdditionalContext)
	}

	// Verify session was upserted as attached/idle.
	attachedSess, err := st.GetSession(ctx, claudeURI)
	if err != nil {
		t.Fatalf("GetSession attached claude session: %v", err)
	}
	if attachedSess.Ownership != "attached" || attachedSess.Status != "idle" {
		t.Fatalf("unexpected attached session state: %+v", attachedSess)
	}

	// Second HandleHookCheck must see no unacked messages and emit {}.
	var hookOut2 bytes.Buffer
	if err := HandleHookCheck(ctx, st, strings.NewReader(hookIn), &hookOut2); err != nil {
		t.Fatalf("HandleHookCheck second call: %v", err)
	}
	if strings.TrimSpace(hookOut2.String()) != "{}" {
		t.Fatalf("expected empty JSON object {} after ack, got %q", hookOut2.String())
	}
}

func TestMaxDepthAndCallStackCycleGuard(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()
	mgr := NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(ctx) })

	// 1. Depth limit reached.
	_, err := mgr.StartHostedSession(ctx, SpawnRequest{
		Driver:    "mock",
		Path:      "reviewer",
		Cwd:       tmpDir,
		MaxDepth:  2,
		CallStack: []string{"lead", "coder"},
	})
	var rpcErr *rpc.Error
	if !errors.As(err, &rpcErr) || rpcErr.Code != rpc.ErrMaxDepthExceeded {
		t.Fatalf("expected rpc.ErrMaxDepthExceeded (-32005) on depth limit, got %v", err)
	}

	// 2. Cycle detected in callStack even when below maxDepth.
	_, err = mgr.StartHostedSession(ctx, SpawnRequest{
		Driver:    "mock",
		Path:      "lead",
		Cwd:       tmpDir,
		MaxDepth:  5,
		CallStack: []string{"lead", "coder"},
	})
	rpcErr = nil
	if !errors.As(err, &rpcErr) || rpcErr.Code != rpc.ErrMaxDepthExceeded {
		t.Fatalf("expected rpc.ErrMaxDepthExceeded (-32005) on cycle, got %v", err)
	}
}

func TestMockWriteAndStructuredOutput(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()
	mgr := NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(ctx) })

	spawned, err := mgr.StartHostedSession(ctx, SpawnRequest{
		Driver: "mock",
		Role:   "builder",
		Cwd:    tmpDir,
		Prompt: "create artifact [write:notes/out.txt:hello-lap]",
		OutputSchema: map[string]any{
			"type":     "object",
			"required": []string{"summary", "passed"},
			"properties": map[string]any{
				"summary": map[string]any{"type": "string"},
				"passed":  map[string]any{"type": "boolean"},
			},
		},
	})
	if err != nil {
		t.Fatalf("StartHostedSession: %v", err)
	}

	data, err := os.ReadFile(filepath.Join(tmpDir, "notes", "out.txt"))
	if err != nil {
		t.Fatalf("read written file: %v", err)
	}
	if string(data) != "hello-lap" {
		t.Fatalf("expected hello-lap, got %q", string(data))
	}

	obj, ok := spawned.StructuredOutput.(map[string]any)
	if !ok {
		t.Fatalf("expected structured map output, got %T (%v)", spawned.StructuredOutput, spawned.StructuredOutput)
	}
	if obj["summary"] != "ok" || obj["passed"] != true {
		t.Fatalf("unexpected structured output: %+v", obj)
	}

	// Also verify explicit [json:...] directive.
	tr, err := mgr.SendTurn(ctx, TurnRequest{
		SessionURI: spawned.SessionURI,
		Prompt:     `return payload [json:{"ok":true,"items":[1,2]}]`,
	})
	if err != nil {
		t.Fatalf("SendTurn [json:...]: %v", err)
	}
	jObj, ok := tr.StructuredOutput.(map[string]any)
	if !ok || jObj["ok"] != true {
		t.Fatalf("expected parsed [json:...] object, got %+v", tr.StructuredOutput)
	}
}

func TestPeerHostStatusInfoAndLifecycleEvents(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()

	sess := &store.Session{
		SessionURI: "lap://mock/lifecycle-1",
		Driver:     "mock",
		Cwd:        tmpDir,
		Status:     "starting",
	}
	host, err := NewPeerHost(ctx, st, sess, MockBackend{}, false)
	if err != nil {
		t.Fatalf("NewPeerHost: %v", err)
	}
	t.Cleanup(func() { _ = host.Stop(ctx) })

	res, err := host.SendTurn(ctx, TurnRequest{
		SessionURI: sess.SessionURI,
		Prompt:     "hello lifecycle",
	})
	if err != nil {
		t.Fatalf("SendTurn: %v", err)
	}

	raw, err := rpc.CallUnix(ctx, host.SocketPath(), "status.get", nil)
	if err != nil {
		t.Fatalf("status.get over UDS: %v", err)
	}
	var info PeerStatusInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		t.Fatalf("unmarshal PeerStatusInfo: %v", err)
	}
	if info.SessionURI != sess.SessionURI || info.Status != "idle" || info.ActiveTurnID != "" {
		t.Fatalf("unexpected status info: %+v", info)
	}
	if info.TurnSeq != 1 || info.LastTurnID != res.TurnID || info.LastTurnStatus != "completed" {
		t.Fatalf("expected turnSeq=1 lastTurnId=%q lastTurnStatus=completed, got %+v", res.TurnID, info)
	}
	if info.QueuedTurnCount != 0 || !strings.Contains(info.LastOutput, "hello lifecycle") {
		t.Fatalf("unexpected queued/lastOutput: %+v", info)
	}

	events, err := st.ListLifecycleEvents(ctx, sess.SessionURI, 0, 20)
	if err != nil {
		t.Fatalf("ListLifecycleEvents: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 lifecycle events (turn_started, turn_completed), got %d: %+v", len(events), events)
	}
	if events[0].Kind != "turn_started" || events[0].TurnSeq != 1 || events[0].TurnID != res.TurnID {
		t.Fatalf("unexpected first lifecycle event: %+v", events[0])
	}
	if events[1].Kind != "turn_completed" || events[1].TurnSeq != 1 || events[1].TurnID != res.TurnID || events[1].EndReason != "completed" {
		t.Fatalf("unexpected second lifecycle event: %+v", events[1])
	}
}

func TestParseCodexQueueOutput(t *testing.T) {
	r1 := parseCodexQueueOutput("Queued message for thread thr_123 and resumed.", true)
	if !r1.Queued || !r1.Resumed || r1.Warning != "" {
		t.Fatalf("expected queued+resumed without warning, got %+v", r1)
	}

	r2 := parseCodexQueueOutput("Queued message.\nWarning: daemon not running; could not resume thread.", true)
	if !r2.Queued || r2.Resumed || r2.Warning == "" {
		t.Fatalf("expected queued+not resumed with warning, got %+v", r2)
	}

	r3 := parseCodexQueueOutput("Queued message for thread thr_123.", false)
	if !r3.Queued || r3.Resumed || r3.Warning != "" {
		t.Fatalf("expected queued+not resumed when resume=false, got %+v", r3)
	}
}
