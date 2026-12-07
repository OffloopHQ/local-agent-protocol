package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("writeFile(%s): %v", path, err)
	}
}

func isolateFinalOnlyEnv(t *testing.T) string {
	t.Helper()
	tmp := t.TempDir()
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_CODEX_HOME", filepath.Join(tmp, "codex"))
	return tmp
}

// TestFinalOnlySubscription_DefaultSilenceAndConvergedDelivery verifies that default delegated
// auto-subscriptions are task-bound (once=true, continuous=false) and final-only ("final,blocker"):
//   - Zero turn_started / turn_paused / turn_progress / stall_detected / peer_reply noise
//   - Waits silently across intermediate tool steps and workPending=true pauses
//   - Delivers exactly 1 converged final notification with outcome=succeeded
//   - Auto-closes as "delivered" and does NOT fire on subsequent unrelated turns
func TestFinalOnlySubscription_DefaultSilenceAndConvergedDelivery(t *testing.T) {
	tmp := isolateFinalOnlyEnv(t)
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	now := time.Now().UnixMilli()
	coordURI := "lap://antigravity/coord-final-only-1"
	targetURI := "lap://antigravity/final-only-target-1"
	transcriptPath := filepath.Join(tmp, "final-only-transcript.jsonl")

	// Initial Turn 1 running with a milestone tool call.
	writeFile(t, transcriptPath, strings.Join([]string{
		`{"type":"USER_INPUT","step_index":1,"content":"Run verification suite"}`,
		`{"type":"PLANNER_RESPONSE","step_index":2,"status":"RUNNING","tool_calls":[{"name":"run_command","args":{"CommandLine":"go test ./..."}}]}`,
	}, "\n")+"\n")

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       coordURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "idle",
			CapabilitiesJSON: `{"surface":"app"}`,
			UpdatedAt:        now,
		},
		{
			SessionURI:       targetURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "running",
			CapabilitiesJSON: fmt.Sprintf(`{"surface":"cli","transcriptPath":%q}`, transcriptPath),
			UpdatedAt:        now,
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Arm default delegated auto-watch (no continuous, no events -> defaults to once=true, "final,blocker").
	rec, err := EnsureDelegatedAutoWatch(ctx, st, mgr, AutoWatchRequest{
		TargetURI:     targetURI,
		SubscriberURI: coordURI,
		TurnStatus:    "running",
		TurnSeq:       0,
		AutoSubscribe: true,
	})
	if err != nil {
		t.Fatalf("EnsureDelegatedAutoWatch: %v", err)
	}
	if !rec.AutoSubscribed || rec.Continuous || !rec.TaskBound || rec.EventFilter != "final,blocker" {
		t.Fatalf("expected task-bound final,blocker default receipt, got %+v", rec)
	}

	// Also send a direct peer reply from target -> coordinator: must arrive natively in inbox
	// with ZERO duplicate [LAP Lifecycle] event=peer_reply watch wrapper under default final,blocker!
	if err := st.SendMessage(ctx, &store.Message{
		ID:        "msg-direct-proactive-1",
		FromURI:   targetURI,
		ToURI:     coordURI,
		Channel:   "direct",
		Body:      "Proactive direct status note from worker",
		CreatedAt: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	workerCtx, cancel := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- RunSubscriptionWorker(workerCtx, st, mgr, rec.SubscriptionID)
		close(workerDone)
	}()
	t.Cleanup(func() {
		cancel()
		for range workerDone {
		}
	})

	// Advance through another milestone step and sleep briefly: must produce ZERO watch notifications!
	time.Sleep(180 * time.Millisecond)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":3,"status":"RUNNING","tool_calls":[{"name":"run_command","args":{"CommandLine":"make check"}}]}`)
	time.Sleep(220 * time.Millisecond)

	if got := countMessagesWithSubstring(ctx, st, coordURI, "[LAP Lifecycle]"); got != 0 {
		msgs, _ := st.InboxMessages(ctx, coordURI, 20)
		t.Fatalf("expected 0 intermediate [LAP Lifecycle] notifications under default final,blocker, got %d: %+v", got, msgs)
	}

	// Now complete Turn 1 cleanly.
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":4,"status":"DONE","content":"FINAL_CONVERGED_RESULT_V1"}`)

	waitForCondition(t, 4*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, coordURI, "FINAL_CONVERGED_RESULT_V1") == 1
	}, "single converged final notification")

	// Worker must exit cleanly and mark subscription "delivered" with taskOutcome="succeeded".
	select {
	case wErr := <-workerDone:
		if wErr != nil {
			t.Fatalf("RunSubscriptionWorker returned error: %v", wErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("expected task-bound RunSubscriptionWorker to exit cleanly after final delivery")
	}

	subAfter, err := st.GetSubscription(ctx, rec.SubscriptionID)
	if err != nil || subAfter.Status != "delivered" || subAfter.TaskOutcome != "succeeded" || !subAfter.Once {
		t.Fatalf("expected delivered task-bound subscription with taskOutcome=succeeded, got %+v err=%v", subAfter, err)
	}

	// Verify exact inbox contents: 1 direct message + 1 final [LAP Lifecycle] notification (zero progress/stall/peer_reply wrapper).
	msgs, _ := st.InboxMessages(ctx, coordURI, 20)
	watchMsgs := 0
	for _, m := range msgs {
		if m.Channel == "watch" {
			watchMsgs++
			if !strings.Contains(m.Body, "outcome=succeeded") || !strings.Contains(m.Body, "FINAL_CONVERGED_RESULT_V1") {
				t.Fatalf("unexpected watch notification body: %s", m.Body)
			}
			for _, noisy := range []string{"event=turn_progress", "event=stall_detected", "event=peer_reply", "event=turn_started", "event=turn_paused"} {
				if strings.Contains(m.Body, noisy) {
					t.Fatalf("unexpected noisy event %q in default final-only notification: %s", noisy, m.Body)
				}
			}
		}
	}
	if watchMsgs != 1 {
		t.Fatalf("expected strictly 1 watch notification, got %d (%+v)", watchMsgs, msgs)
	}
}

// TestFinalOnlySubscription_CoexistenceWithExistingPatrolNeverClobbers verifies that an existing
// explicit patrol subscription (continuous=true, includeProgress=true, stallTimeoutMs=180000, like
// live sub-9a4eb5d93b6a) is NEVER hijacked, reused, or overwritten by a delegated task-bound
// final,blocker auto-subscription on the exact same (target, subscriber) pair.
func TestFinalOnlySubscription_CoexistenceWithExistingPatrolNeverClobbers(t *testing.T) {
	tmp := isolateFinalOnlyEnv(t)
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	now := time.Now().UnixMilli()
	coordURI := "lap://codex/coord-coexist-1"
	targetURI := "lap://antigravity/sess-coexist-target"
	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{SessionURI: coordURI, Driver: "codex", Ownership: "observed", Status: "idle", CapabilitiesJSON: `{"surface":"cli"}`, UpdatedAt: now},
		{SessionURI: targetURI, Driver: "antigravity", Ownership: "managed", Status: "running", CapabilitiesJSON: `{"surface":"cli"}`, UpdatedAt: now},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Existing explicit patrol subscription (models live sub-9a4eb5d93b6a).
	patrolSub, reused, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:                 "sub-existing-patrol",
		DedupKey:           SubscriptionDedupKeyWithFilter(targetURI, coordURI, "auto", "quiescent", "", false, store.LegacyProgressWatchEventFilter, 0),
		TargetURI:          targetURI,
		SubscriberURI:      coordURI,
		TurnScope:          "auto",
		WaitUntil:          "quiescent",
		Once:               false,
		IncludeProgress:    true,
		EventFilter:        store.LegacyProgressWatchEventFilter,
		ProgressIntervalMs: 60000,
		StallTimeoutMs:     180000,
		ExpiresAtMs:        now + 3_600_000,
	})
	if err != nil || reused || patrolSub.ID != "sub-existing-patrol" {
		t.Fatalf("create patrol sub: sub=%+v reused=%v err=%v", patrolSub, reused, err)
	}

	// 2. Delegated task-bound auto-watch on the exact same (target, subscriber) pair MUST NOT
	// reuse or overwrite sub-existing-patrol!
	autoRec, err := EnsureDelegatedAutoWatch(ctx, st, mgr, AutoWatchRequest{
		TargetURI:     targetURI,
		SubscriberURI: coordURI,
		TurnStatus:    "running",
		TurnSeq:       0,
		AutoSubscribe: true,
	})
	if err != nil {
		t.Fatalf("EnsureDelegatedAutoWatch: %v", err)
	}
	if autoRec.SubscriptionReused || autoRec.SubscriptionID == patrolSub.ID {
		t.Fatalf("task-bound final,blocker auto-subscription hijacked existing patrol subscription %q! receipt=%+v", patrolSub.ID, autoRec)
	}
	if autoRec.EventFilter != "final,blocker" || autoRec.Continuous || !autoRec.TaskBound {
		t.Fatalf("expected task-bound final,blocker receipt, got %+v", autoRec)
	}

	// Verify existing patrol subscription remained completely untouched.
	patrolReloaded, err := st.GetSubscription(ctx, patrolSub.ID)
	if err != nil || !patrolReloaded.IncludeProgress || patrolReloaded.StallTimeoutMs != 180000 || patrolReloaded.Once || patrolReloaded.EventFilter != store.LegacyProgressWatchEventFilter {
		t.Fatalf("existing patrol subscription was clobbered: %+v err=%v", patrolReloaded, err)
	}

	// Calling EnsureDelegatedAutoWatch a second time for the SAME in-flight task (same filter & baseline)
	// DOES deduplicate and reuse autoRec.SubscriptionID without creating a 3rd row.
	autoRec2, err := EnsureDelegatedAutoWatch(ctx, st, mgr, AutoWatchRequest{
		TargetURI:     targetURI,
		SubscriberURI: coordURI,
		TurnStatus:    "running",
		TurnSeq:       0,
		AutoSubscribe: true,
	})
	if err != nil || !autoRec2.SubscriptionReused || autoRec2.SubscriptionID != autoRec.SubscriptionID {
		t.Fatalf("expected same in-flight task to deduplicate onto %q, got %+v err=%v", autoRec.SubscriptionID, autoRec2, err)
	}
}

// TestFinalOnlySubscription_TimeoutOutcomeAndOptInEvents verifies:
//   - Subscription TTL expiry records durable timed_out event, sets task_outcome="timed_out", and
//     delivers an explicit outcome=timed_out notification.
//   - Opting into events=["final","blocker","lifecycle"] emits turn_started when requested.
func TestFinalOnlySubscription_TimeoutOutcomeAndOptInEvents(t *testing.T) {
	tmp := isolateFinalOnlyEnv(t)
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	now := time.Now().UnixMilli()
	coordURI := "lap://antigravity/coord-timeout-1"
	targetURI := "lap://antigravity/timeout-target-1"
	transcriptPath := filepath.Join(tmp, "timeout-transcript.jsonl")
	writeFile(t, transcriptPath, strings.Join([]string{
		`{"type":"USER_INPUT","step_index":1,"content":"Long running task"}`,
		`{"type":"PLANNER_RESPONSE","step_index":2,"status":"RUNNING","tool_calls":[{"name":"run_command"}]}`,
	}, "\n")+"\n")

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{SessionURI: coordURI, Driver: "antigravity", Ownership: "observed", Status: "idle", CapabilitiesJSON: `{"surface":"app"}`, UpdatedAt: now},
		{SessionURI: targetURI, Driver: "antigravity", Ownership: "observed", Status: "running", CapabilitiesJSON: fmt.Sprintf(`{"surface":"cli","transcriptPath":%q}`, transcriptPath), UpdatedAt: now},
	}); err != nil {
		t.Fatal(err)
	}

	// Short TTL (350ms) with opt-in lifecycle event.
	rec, err := EnsureDelegatedAutoWatch(ctx, st, mgr, AutoWatchRequest{
		TargetURI:     targetURI,
		SubscriberURI: coordURI,
		TurnStatus:    "running",
		TurnSeq:       0,
		AutoSubscribe: true,
		Events:        []string{"final", "blocker", "lifecycle"},
		TTL:           350 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("EnsureDelegatedAutoWatch: %v", err)
	}
	if rec.EventFilter != "final,blocker,lifecycle" {
		t.Fatalf("expected normalized eventFilter=final,blocker,lifecycle, got %+v", rec)
	}

	if err := RunSubscriptionWorker(ctx, st, mgr, rec.SubscriptionID); err != nil {
		t.Fatalf("RunSubscriptionWorker: %v", err)
	}

	subAfter, err := st.GetSubscription(ctx, rec.SubscriptionID)
	if err != nil || subAfter.Status != "timed_out" || subAfter.TaskOutcome != "timed_out" {
		t.Fatalf("expected timed_out status & taskOutcome, got %+v err=%v", subAfter, err)
	}
	if got := countMessagesWithSubstring(ctx, st, coordURI, "outcome=timed_out"); got != 1 {
		msgs, _ := st.InboxMessages(ctx, coordURI, 20)
		t.Fatalf("expected 1 outcome=timed_out notification, got %d (%+v)", got, msgs)
	}
	if got := countMessagesWithSubstring(ctx, st, coordURI, "event=turn_started"); got != 1 {
		msgs, _ := st.InboxMessages(ctx, coordURI, 20)
		t.Fatalf("expected 1 opt-in event=turn_started notification, got %d (%+v)", got, msgs)
	}
}

// TestFinalOnlySubscription_StalePreviousTurnMilestoneNeverBleedsIntoNewTurn verifies the regression
// where Turn #1 completed with milestone M1, and Turn #2 started on a managed PeerHost before Turn #2
// flushed its own raw transcript entry: probeManagedSession MUST NOT overlay M1 onto Turn #2.
func TestFinalOnlySubscription_StalePreviousTurnMilestoneNeverBleedsIntoNewTurn(t *testing.T) {
	tmp := isolateFinalOnlyEnv(t)
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	// Spawn a managed mock session and complete Turn #1.
	spawned, err := mgr.StartHostedSession(ctx, runtime.SpawnRequest{
		Driver: "mock",
		Cwd:    tmp,
		Prompt: "turn 1 done",
	})
	if err != nil {
		t.Fatalf("StartHostedSession: %v", err)
	}
	// Attach a Codex-style raw transcript containing ONLY completed Turn #1 with milestone M1.
	rawPath := filepath.Join(tmp, "managed-stale-milestone.jsonl")
	t1Start := time.Now().Add(-2 * time.Second).UTC().Format(time.RFC3339Nano)
	t1End := time.Now().Add(-1 * time.Second).UTC().Format(time.RFC3339Nano)
	writeFile(t, rawPath, strings.Join([]string{
		fmt.Sprintf(`{"timestamp":%q,"type":"event_msg","payload":{"type":"task_started","turn_id":"raw-t1"}}`, t1Start),
		fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"function_call","name":"exec_command","arguments":"{\"cmd\":\"OLD_M1_MIGRATION\"}"}}`, t1Start),
		fmt.Sprintf(`{"timestamp":%q,"type":"event_msg","payload":{"type":"task_complete","turn_id":"raw-t1","last_agent_message":"turn 1 done"}}`, t1End),
	}, "\n")+"\n")

	sess, err := st.GetSession(ctx, spawned.SessionURI)
	if err != nil || sess == nil {
		t.Fatalf("GetSession: %v", err)
	}
	sess.Driver = "codex"
	caps := map[string]any{"surface": "cli", "transcriptPath": rawPath}
	b, _ := json.Marshal(caps)
	sess.CapabilitiesJSON = string(b)
	if err := st.UpsertSession(ctx, sess); err != nil {
		t.Fatal(err)
	}

	// Start Turn #2 (running for 1200ms) while rawPath STILL only has completed Turn #1!
	doneCh := make(chan error, 1)
	go func() {
		_, sErr := mgr.SendTurn(ctx, runtime.TurnRequest{
			SessionURI: spawned.SessionURI,
			Prompt:     "SLEEP:1200ms turn 2 running",
		})
		doneCh <- sErr
	}()

	var snap *TurnProbeSnapshot
	waitForCondition(t, 2*time.Second, func() bool {
		s, pErr := ProbeSessionTurnState(ctx, st, mgr, spawned.SessionURI)
		if pErr == nil && s != nil && s.TurnSeq >= 2 && s.TurnState == "running" {
			snap = s
			return true
		}
		return false
	}, "running Turn #2 snapshot")
	if strings.Contains(snap.MilestoneSummary, "OLD_M1_MIGRATION") || snap.MilestoneFP != "" {
		t.Fatalf("Turn #1 stale milestone bled into Turn #2! summary=%q fp=%q", snap.MilestoneSummary, snap.MilestoneFP)
	}
	if err := <-doneCh; err != nil {
		t.Fatalf("SendTurn(2): %v", err)
	}
}

// TestDiscoverManagedAntigravityTranscript_FailClosedAndCwdPromptCorrelation reproduces the
// msg-fede19fc6c21adf2 / msg-b49696d6049be86b cross-session misbinding bug using isolated synthetic
// fixtures and verifies fail-closed identity/cwd/launch/prompt correlation.
func TestDiscoverManagedAntigravityTranscript_FailClosedAndCwdPromptCorrelation(t *testing.T) {
	tmp := isolateFinalOnlyEnv(t)
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	cliBrain := filepath.Join(tmp, "gemini", "antigravity-cli", "brain")
	otherCwd := filepath.Join(tmp, "ws-unrelated-relay")
	taskCwd := filepath.Join(tmp, "ws-target-sdk-task")
	if err := os.MkdirAll(otherCwd, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(taskCwd, 0o755); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UnixMilli()
	spawnAt := now

	// 1. Unrelated stopped native CLI session modified 30s BEFORE managed session spawned, in a different cwd.
	unrelatedConvID := "2988678e-3a69-4c9f-aea0-ec18a1f09d26"
	unrelatedPath := filepath.Join(cliBrain, unrelatedConvID, ".system_generated", "logs", "transcript.jsonl")
	if err := os.MkdirAll(filepath.Dir(unrelatedPath), 0o755); err != nil {
		t.Fatal(err)
	}
	oldTS := time.UnixMilli(spawnAt - 30_000).UTC().Format(time.RFC3339Nano)
	unrelatedLine, _ := json.Marshal(map[string]any{
		"timestamp": oldTS,
		"type":      "USER",
		"content":   fmt.Sprintf("<user_information>\nCommand Working Directory: %s\n</user_information>\n<USER_REQUEST>\nFix unrelated relay gateway\n</USER_REQUEST>", otherCwd),
	})
	writeFile(t, unrelatedPath, string(unrelatedLine)+"\n")
	oldTime := time.UnixMilli(spawnAt - 30_000)
	_ = os.Chtimes(unrelatedPath, oldTime, oldTime)

	// 2. Managed Antigravity session spawned at spawnAt in taskCwd, before its own transcript flushes.
	managedURI := "lap://antigravity/sess-cdb3d4eaa4ed52b3"
	managedSess := &store.Session{
		SessionURI:       managedURI,
		Driver:           "antigravity",
		Ownership:        "managed",
		Cwd:              taskCwd,
		ProcStartMs:      spawnAt,
		Status:           "running",
		CapabilitiesJSON: `{"surface":"cli"}`,
		UpdatedAt:        spawnAt,
	}
	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		managedSess,
		{
			SessionURI:       "lap://antigravity/" + unrelatedConvID,
			Driver:           "antigravity",
			Ownership:        "observed",
			Cwd:              otherCwd,
			Status:           "stopped",
			CapabilitiesJSON: `{"surface":"cli"}`,
			UpdatedAt:        spawnAt - 30_000,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.InsertTranscriptEventsBatch(ctx, []*store.TranscriptEvent{
		{
			SessionURI:  managedURI,
			TurnID:      "turn-1",
			Seq:         1,
			Role:        "user",
			Kind:        "message",
			TextSnippet: "Audit Telic SDK verification pipeline",
			CreatedAt:   spawnAt,
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Before real transcript exists: MUST fail closed and NEVER bind unrelatedConvID!
	gotConv, gotPath := discoverManagedAntigravityTranscript(ctx, st, managedSess)
	if gotConv != "" || gotPath != "" {
		t.Fatalf("expected fail-closed empty discovery before real transcript flushes, got conv=%q path=%q", gotConv, gotPath)
	}

	// 3. Real native CLI transcript flushes with matching cwd, launch time, and prompt.
	realConvID := "7b7f7397-91a9-4493-838d-5e5e71800bf1"
	realPath := filepath.Join(cliBrain, realConvID, ".system_generated", "logs", "transcript.jsonl")
	if err := os.MkdirAll(filepath.Dir(realPath), 0o755); err != nil {
		t.Fatal(err)
	}
	realTS := time.UnixMilli(spawnAt + 500).UTC().Format(time.RFC3339Nano)
	realLine, _ := json.Marshal(map[string]any{
		"timestamp": realTS,
		"type":      "USER",
		"content":   fmt.Sprintf("<user_information>\nCommand Working Directory: %s\n</user_information>\n<USER_REQUEST>\nAudit Telic SDK verification pipeline\n</USER_REQUEST>", taskCwd),
	})
	writeFile(t, realPath, string(realLine)+"\n")

	gotConv, gotPath = discoverManagedAntigravityTranscript(ctx, st, managedSess)
	if gotConv != realConvID || gotPath != realPath {
		t.Fatalf("expected discovery to bind realConvID=%q, got conv=%q path=%q", realConvID, gotConv, gotPath)
	}
}
