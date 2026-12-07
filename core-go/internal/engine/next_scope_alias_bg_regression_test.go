package engine

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func appendJSONLine(t *testing.T, path string, line string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	if _, err := f.WriteString(line + "\n"); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// TestNextScopeBaseline_NeverDecrementsOrRedeliversHistoricalInFlightEvent reproduces the exact
// live v0.1.5 trace on sess-cdb3d4eaa4ed52b3 / sub-c4ff9347e844:
//  1. A managed Antigravity PeerHost (legacy status.get with TurnSeq=0, ActiveTurnID="turn-f9e",
//     Status="running") is bound to a native Antigravity transcript where step 577 launched task-577,
//     step 579 emitted a "Background command is still running after 900s" heartbeat, step 581 ran
//     manage_task status=RUNNING, and step 584 finished planner text waiting for task-577.
//  2. Aliased external `step:*` lifecycle events + a historical turn_quiescent row at turn_seq=12
//     exist in lifecycle_events.
//  3. ProbeSessionTurnState MUST report TurnState="running", WorkPending=true,
//     EndReason="awaiting_background_tasks", and coalesce the active turn as "running".
//  4. ComputeSubscriptionBaseline(..., "next", true) MUST NOT decrement baselineTurnSeq (stays 12,
//     never 11!), and RunSubscriptionWorker MUST deliver 0 notifications for historical turn #12 /
//     eventSeq <= baselineEventSeq, delivering ONLY when a genuinely new turn #13 completes.
func TestNextScopeBaseline_NeverDecrementsOrRedeliversHistoricalInFlightEvent(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	t.Setenv("LAP_HOME", tmpDir)
	t.Setenv("HOME", tmpDir)
	st, err := store.Open(ctx, filepath.Join(tmpDir, "state.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	// Build raw Antigravity transcript reproducing steps 577 -> 579 (still running) -> 581 (Status: RUNNING) -> 584 (Waiting).
	transcriptPath := filepath.Join(tmpDir, "transcript.jsonl")
	appendJSONLine(t, transcriptPath, `{"step_index":570,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"Run full pre-push verification"}`)
	appendJSONLine(t, transcriptPath, `{"step_index":577,"source":"TOOL","type":"GENERIC","status":"RUNNING","content":"Created At: 2026-12-07T14:31:45Z\nTool is running as a background task with task id: 7b7f7397-test/task-577\nTask Description: cargo test"}`)
	appendJSONLine(t, transcriptPath, `{"step_index":578,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"Running the complete pre-push verification suite."}`)
	appendJSONLine(t, transcriptPath, `{"step_index":579,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","content":"[Message] timestamp=2026-12-07T14:46:56Z sender=7b7f7397-test/task-577 priority=MESSAGE_PRIORITY_HIGH content=Background command is still running after 900s: cargo test"}`)
	appendJSONLine(t, transcriptPath, `{"step_index":581,"source":"TOOL","type":"GENERIC","status":"DONE","content":"Created At: 2026-12-07T14:47:09Z\nCompleted At: 2026-12-07T14:47:10Z\nTask: 7b7f7397-test/task-577\nStatus: RUNNING\nLog: /tmp/task-577.log"}`)
	appendJSONLine(t, transcriptPath, `{"step_index":584,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"tests/harness is actively running at 78% CPU. Waiting for task-577 to finish."}`)

	sockDir, err := os.MkdirTemp("", "lap-next-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "p.sock")

	var mu sync.Mutex
	statusInfo := runtime.PeerStatusInfo{
		Status:       "running",
		ActiveTurnID: "turn-f9e2e9ef006993b7",
		TurnSeq:      0, // legacy PeerHost binary does not emit turnSeq
	}
	ln, err := rpc.ListenUnix(sockPath, func(_ context.Context, req rpc.Request) (any, *rpc.Error) {
		if req.Method == "status.get" {
			mu.Lock()
			cp := statusInfo
			mu.Unlock()
			return cp, nil
		}
		return nil, &rpc.Error{Code: -32601, Message: "not found"}
	})
	if err != nil {
		t.Fatalf("rpc.ListenUnix: %v", err)
	}
	defer ln.Close()

	now := time.Now().UnixMilli()
	managedURI := "lap://antigravity/sess-cdb3test"
	nativeURI := "lap://antigravity/7b7f7397-test"
	coordURI := "lap://codex/coord-next-test"
	capsBytes, _ := json.Marshal(map[string]any{
		"nativeConversationId": "7b7f7397-test",
		"nativeSessionUri":     nativeURI,
		"surface":              "cli",
		"transcriptPath":       transcriptPath,
	})
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       managedURI,
		Driver:           "antigravity",
		Ownership:        "managed",
		Status:           "running",
		SocketPath:       sockPath,
		Cwd:              tmpDir,
		CapabilitiesJSON: string(capsBytes),
		UpdatedAt:        now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: nativeURI,
		Driver:     "antigravity",
		Ownership:  "observed",
		Status:     "stopped",
		Cwd:        tmpDir,
		UpdatedAt:  now - 5000,
	}); err != nil {
		t.Fatal(err)
	}

	// Seed aliased external `step:*` events on nativeURI + historical managed rows at turn_seq=1 and turn_seq=12.
	_, _, _ = st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID: "ev-ext-step575", SessionURI: nativeURI, TurnID: "step:575", TurnSeq: 11,
		Method: "event.turn", Kind: "turn_quiescent", Status: "completed", EndReason: "planner_turn_done", CreatedAt: now - 4000,
	})
	_, _, _ = st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID: "ev-ext-step579", SessionURI: nativeURI, TurnID: "step:579", TurnSeq: 12,
		Method: "event.turn", Kind: "turn_quiescent", Status: "completed", EndReason: "planner_turn_done", CreatedAt: now - 3000,
	})
	_, _, _ = st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID: "ev-mgd-t1", SessionURI: managedURI, TurnID: "turn-f9e2e9ef006993b7", TurnSeq: 1,
		Method: "event.turn", Kind: "turn_started", Status: "running", EndReason: "turn_running", CreatedAt: now - 2000,
	})
	_, _, _ = st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID: "ev-mgd-t12-start", SessionURI: managedURI, TurnID: "turn-f9e2e9ef006993b7", TurnSeq: 12,
		Method: "event.turn", Kind: "turn_started", Status: "running", EndReason: "turn_running", CreatedAt: now - 1000,
	})
	_, histSeq, err := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID: "ev-mgd-t12-quiescent", SessionURI: managedURI, TurnID: "turn-f9e2e9ef006993b7", TurnSeq: 12,
		Method: "event.turn", Kind: "turn_quiescent", Status: "completed", EndReason: "planner_turn_done",
		OutputSnippet: "Waiting for task-577 to finish.", CreatedAt: now - 500,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. ProbeSessionTurnState MUST preserve running + WorkPending=true + awaiting_background_tasks.
	snap, err := ProbeSessionTurnState(ctx, st, nil, managedURI)
	if err != nil {
		t.Fatalf("ProbeSessionTurnState: %v", err)
	}
	if snap.TurnState != "running" || !snap.WorkPending || snap.EndReason != "awaiting_background_tasks" {
		t.Fatalf("expected running + WorkPending=true + awaiting_background_tasks, got state=%q workPending=%v endReason=%q",
			snap.TurnState, snap.WorkPending, snap.EndReason)
	}
	for _, tr := range snap.Turns {
		if strings.HasPrefix(tr.TurnID, "step:") {
			t.Fatalf("aliased external step:* turn leaked into managed snap.Turns: %+v", snap.Turns)
		}
		if tr.TurnID == "turn-f9e2e9ef006993b7" && tr.Status != "running" {
			t.Fatalf("active PeerHost turn must remain running, got %+v", tr)
		}
	}

	// 2. ComputeSubscriptionBaseline with explicit "next" MUST keep baselineTurnSeq == 12 (NEVER 11!).
	effScope, baseTurn, baseEv, initTerm, _ := ComputeSubscriptionBaseline(snap, histSeq, "next", true)
	if effScope != "next" || baseTurn != 12 || baseEv != histSeq || initTerm {
		t.Fatalf("expected next-scope baseline (next, turn=12, ev=%d, initTerm=false), got (%q, %d, %d, %v)",
			histSeq, effScope, baseTurn, baseEv, initTerm)
	}

	// 3. RunSubscriptionWorker on `--scope next` MUST NOT deliver historical turn #12 / histSeq,
	// and MUST deliver ONLY when a genuinely new turn #13 completes!
	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:               "sub-next-strict-test",
		DedupKey:         SubscriptionDedupKeyWithFilter(managedURI, coordURI, "next", "quiescent", "", false, "final,blocker", baseTurn),
		TargetURI:        managedURI,
		SubscriberURI:    coordURI,
		TurnScope:        effScope,
		WaitUntil:        "quiescent",
		BaselineTurnSeq:  baseTurn,
		BaselineEventSeq: baseEv,
		Once:             false,
		Status:           "active",
		EventFilter:      "final,blocker",
		ExpiresAtMs:      now + 60_000,
	})
	if err != nil {
		t.Fatal(err)
	}

	workerCtx, cancelWorker := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- RunSubscriptionWorker(workerCtx, st, nil, sub.ID)
	}()

	// Wait across several poll cycles while turn #12 is running; inbox MUST remain empty.
	time.Sleep(300 * time.Millisecond)
	if msgs, _ := st.InboxMessages(ctx, coordURI, 20); len(msgs) != 0 {
		cancelWorker()
		<-workerDone
		t.Fatalf("expected 0 notifications for historical turn #12 under --scope next, got %+v", msgs)
	}

	// Now complete turn #13 (> baseline 12, evSeq > histSeq): worker MUST deliver turn #13!
	appendJSONLine(t, transcriptPath, `{"step_index":590,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","content":"Task id \"7b7f7397-test/task-577\" finished with result: Command exited with code 0."}`)
	appendJSONLine(t, transcriptPath, `{"step_index":591,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"All verification passed for turn 13."}`)
	_, _, _ = st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID: "ev-mgd-t13-end", SessionURI: managedURI, TurnID: "turn-next-13", TurnSeq: 13,
		Method: "event.turn", Kind: "turn_completed", Status: "completed", EndReason: "completed",
		OutputSnippet: "All verification passed for turn 13.", CreatedAt: time.Now().UnixMilli(),
	})
	mu.Lock()
	statusInfo = runtime.PeerStatusInfo{
		Status:         "idle",
		ActiveTurnID:   "",
		LastTurnID:     "turn-next-13",
		LastTurnStatus: "completed",
		TurnSeq:        13,
		LastOutput:     "All verification passed for turn 13.",
	}
	mu.Unlock()

	deadline := time.Now().Add(4 * time.Second)
	var gotMsgs []store.Message
	for time.Now().Before(deadline) {
		gotMsgs, _ = st.InboxMessages(ctx, coordURI, 20)
		if len(gotMsgs) > 0 {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	cancelWorker()
	<-workerDone

	if len(gotMsgs) != 1 || !strings.Contains(gotMsgs[0].Body, "turn-next-13") || !strings.Contains(gotMsgs[0].Body, "All verification passed for turn 13.") {
		t.Fatalf("expected exactly 1 notification for turn-next-13, got %+v", gotMsgs)
	}
}

// TestCurrentScopeSubscription_WaitsWhileAntigravityBgTaskStillRunningAfterHeartbeat verifies
// that an observed or managed Antigravity session with a running background task whose only
// SYSTEM_MESSAGE so far is "Background command is still running after 900s" (plus manage_task
// Status: RUNNING) does NOT prematurely trigger turn_quiescent on --scope current.
func TestCurrentScopeSubscription_WaitsWhileAntigravityBgTaskStillRunningAfterHeartbeat(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	t.Setenv("LAP_HOME", tmpDir)
	t.Setenv("HOME", tmpDir)
	st, err := store.Open(ctx, filepath.Join(tmpDir, "state.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	transcriptPath := filepath.Join(tmpDir, "transcript.jsonl")
	appendJSONLine(t, transcriptPath, `{"step_index":570,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"Run harness"}`)
	appendJSONLine(t, transcriptPath, `{"step_index":577,"source":"TOOL","type":"GENERIC","status":"RUNNING","content":"Created At: 2026-12-07T14:31:45Z\nTool is running as a background task with task id: conv-bg/task-577\nTask Description: cargo test"}`)
	appendJSONLine(t, transcriptPath, `{"step_index":579,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","content":"[Message] timestamp=2026-12-07T14:46:56Z sender=conv-bg/task-577 priority=MESSAGE_PRIORITY_HIGH content=Background command is still running after 900s: cargo test"}`)
	appendJSONLine(t, transcriptPath, `{"step_index":581,"source":"TOOL","type":"GENERIC","status":"DONE","content":"Created At: 2026-12-07T14:47:09Z\nCompleted At: 2026-12-07T14:47:10Z\nTask: conv-bg/task-577\nStatus: RUNNING"}`)
	appendJSONLine(t, transcriptPath, `{"step_index":584,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"Waiting for task-577 to finish."}`)

	uri := "lap://antigravity/conv-bg"
	capsBytes, _ := json.Marshal(map[string]any{"surface": "cli", "transcriptPath": transcriptPath})
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       uri,
		Driver:           "antigravity",
		Ownership:        "attached",
		Status:           "running",
		Cwd:              tmpDir,
		CapabilitiesJSON: string(capsBytes),
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	snap, err := ProbeSessionTurnState(ctx, st, nil, uri)
	if err != nil {
		t.Fatalf("ProbeSessionTurnState: %v", err)
	}
	if !snap.WorkPending || snap.EndReason != "awaiting_background_tasks" {
		t.Fatalf("expected WorkPending=true & awaiting_background_tasks while task-577 is still running, got workPending=%v endReason=%q state=%q",
			snap.WorkPending, snap.EndReason, snap.TurnState)
	}

	resCh := make(chan *WatchResult, 1)
	go func() {
		r, _ := WaitForCompletion(ctx, st, nil, WatchOptions{
			SessionURI:   uri,
			TurnScope:    "current",
			WaitUntil:    "quiescent",
			Timeout:      3 * time.Second,
			PollInterval: 30 * time.Millisecond,
		})
		resCh <- r
	}()

	select {
	case r := <-resCh:
		t.Fatalf("WaitForCompletion(current/quiescent) fired prematurely while task-577 still running: %+v", r)
	case <-time.After(180 * time.Millisecond):
	}

	// Now task-577 finishes and the planner emits its real final response.
	appendJSONLine(t, transcriptPath, `{"step_index":590,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","content":"Task id \"conv-bg/task-577\" finished with result: Command exited with code 0."}`)
	appendJSONLine(t, transcriptPath, `{"step_index":591,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"task-577 passed; all 226 harness tests green."}`)

	select {
	case r := <-resCh:
		if r == nil || r.TimedOut || r.WorkPending || !strings.Contains(r.LatestOutput, "226 harness tests green") {
			t.Fatalf("expected true quiescent completion after task-577 finished, got %+v", r)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for true quiescent completion after task-577 finished")
	}
}
