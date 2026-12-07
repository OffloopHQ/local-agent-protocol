package engine

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, desc)
}

func countMessagesWithSubstring(ctx context.Context, st *store.Store, recipientURI, substr string) int {
	msgs, err := st.ListMessages(ctx, recipientURI, true, "", 100)
	if err != nil {
		return 0
	}
	count := 0
	for _, m := range msgs {
		if strings.Contains(m.Body, substr) {
			count++
		}
	}
	return count
}

// 1. Throttled semantic milestones + deduplication + observationMode=polled_degraded.
func TestProactiveWatch_ThrottledMilestonesAndDedup(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	targetURI := "lap://antigravity/proactive-progress-1"
	subURI := "lap://claude-code/observer-progress"
	transcriptPath := filepath.Join(tmp, "progress-transcript.jsonl")

	appendLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":1,"content":"Refactor storage layer"}`)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":2,"status":"RUNNING","tool_calls":[{"name":"update_focus","args":{"focus":"Phase 1: Reading store schemas"}}]}`)

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       targetURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "running",
			CapabilitiesJSON: `{"surface":"app","transcriptPath":` + mustJSONString(transcriptPath) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI: subURI,
			Driver:     "claude-code",
			Ownership:  "observed",
			Status:     "idle",
			UpdatedAt:  now,
		},
	}); err != nil {
		t.Fatalf("UpsertSessionsBatch: %v", err)
	}

	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:                 "sub-proactive-progress",
		TargetURI:          targetURI,
		SubscriberURI:      subURI,
		TurnScope:          "auto",
		WaitUntil:          "quiescent",
		IncludeProgress:    true,
		ProgressIntervalMs: 180,
		StallTimeoutMs:     -1, // disable stall alerts for this test
		Status:             "active",
		ExpiresAtMs:        now + 30_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription: %v", err)
	}

	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- RunSubscriptionWorker(workerCtx, st, mgr, sub.ID)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	// Rapid updates within the first progressIntervalMs window should coalesce into at most 1 milestone.
	time.Sleep(40 * time.Millisecond)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":3,"status":"RUNNING","tool_calls":[{"name":"update_focus","args":{"focus":"Phase 2: Editing SQL migrations"}}]}`)

	waitForCondition(t, 3*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, subURI, "event=turn_progress") == 1
	}, "first throttled turn_progress notification")

	msgs, err := st.ListMessages(ctx, subURI, true, "", 50)
	if err != nil {
		t.Fatalf("ListMessages: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("expected exactly 1 coalesced progress message, got %d: %+v", len(msgs), msgs)
	}
	if !strings.Contains(msgs[0].Body, "observationMode=polled_degraded") {
		t.Fatalf("expected observationMode=polled_degraded in progress body, got: %s", msgs[0].Body)
	}
	if !strings.Contains(msgs[0].Body, "Phase 2: Editing SQL migrations") {
		t.Fatalf("expected latest coalesced milestone in body, got: %s", msgs[0].Body)
	}

	// Waiting longer with identical milestone must emit 0 duplicates.
	time.Sleep(350 * time.Millisecond)
	if got := countMessagesWithSubstring(ctx, st, subURI, "event=turn_progress"); got != 1 {
		t.Fatalf("expected 0 duplicate progress notifications for unchanged milestone, got total=%d", got)
	}

	// Emitting a new semantic milestone after the interval fires once more.
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":4,"status":"RUNNING","tool_calls":[{"name":"update_focus","args":{"focus":"Phase 3: Running race tests"}}]}`)
	waitForCondition(t, 3*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, subURI, "Phase 3: Running race tests") == 1
	}, "second turn_progress notification for new milestone")

	if got := countMessagesWithSubstring(ctx, st, subURI, "event=turn_progress"); got != 2 {
		t.Fatalf("expected exactly 2 turn_progress notifications, got %d", got)
	}
}

// 2. Immediate session_blocked on ask_question, subscription stays active, resume to turn_quiescent.
func TestProactiveWatch_BlockedImmediateAndResumeToQuiescent(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	targetURI := "lap://antigravity/proactive-blocked-1"
	subURI := "lap://claude-code/observer-blocked"
	transcriptPath := filepath.Join(tmp, "blocked-transcript.jsonl")

	appendLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":1,"content":"Deploy release"}`)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":2,"status":"RUNNING","tool_calls":[{"name":"read_file","args":{"Path":"README.md"}}]}`)

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       targetURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "running",
			CapabilitiesJSON: `{"surface":"app","transcriptPath":` + mustJSONString(transcriptPath) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI: subURI,
			Driver:     "claude-code",
			Ownership:  "observed",
			Status:     "idle",
			UpdatedAt:  now,
		},
	}); err != nil {
		t.Fatalf("UpsertSessionsBatch: %v", err)
	}

	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:                 "sub-proactive-blocked",
		TargetURI:          targetURI,
		SubscriberURI:      subURI,
		TurnScope:          "auto",
		WaitUntil:          "quiescent",
		Once:               false,
		IncludeProgress:    false,
		ProgressIntervalMs: -1,
		StallTimeoutMs:     -1,
		Status:             "active",
		ExpiresAtMs:        now + 30_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription: %v", err)
	}

	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- RunSubscriptionWorker(workerCtx, st, mgr, sub.ID)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	// Trigger ask_question -> immediate session_blocked.
	time.Sleep(80 * time.Millisecond)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":3,"status":"DONE","tool_calls":[{"name":"ask_question","args":{"questions":[{"question":"Proceed with production rollout?"}]}}]}`)

	waitForCondition(t, 3*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, subURI, "event=session_blocked") == 1
	}, "immediate session_blocked notification")

	msgs, _ := st.ListMessages(ctx, subURI, true, "", 50)
	if !strings.Contains(msgs[0].Body, "Proceed with production rollout?") || !strings.Contains(msgs[0].Body, "reason=question") {
		t.Fatalf("expected blocker detail & reason=question in body, got: %s", msgs[0].Body)
	}

	// Subscription MUST remain active and must NOT duplicate the same blocker.
	time.Sleep(250 * time.Millisecond)
	reloaded, err := st.GetSubscription(ctx, sub.ID)
	if err != nil {
		t.Fatalf("GetSubscription: %v", err)
	}
	if reloaded.Status != "active" {
		t.Fatalf("expected subscription to remain active after session_blocked, got %q", reloaded.Status)
	}
	if got := countMessagesWithSubstring(ctx, st, subURI, "event=session_blocked"); got != 1 {
		t.Fatalf("expected exactly 1 session_blocked notification, got %d", got)
	}

	// Follow-up user answer + final PLANNER_RESPONSE triggers turn_quiescent.
	appendLine(t, transcriptPath, `{"type":"GENERIC","step_index":4,"status":"DONE","content":"User answered: Yes, proceed."}`)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":5,"status":"DONE","content":"Production rollout completed cleanly."}`)

	waitForCondition(t, 3*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, subURI, "event=turn_quiescent") == 1
	}, "turn_quiescent after resuming from blocked")
}

// 3. Direct peer_reply correlation & strict anti-loop exclusion of channel='watch'.
func TestProactiveWatch_PeerReplyCorrelationAndAntiLoop(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	targetURI := "lap://antigravity/proactive-reply-1"
	subURI := "lap://claude-code/observer-reply"
	transcriptPath := filepath.Join(tmp, "reply-transcript.jsonl")

	appendLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":1,"content":"Investigate flaky test"}`)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":2,"status":"RUNNING","tool_calls":[{"name":"run_command"}]}`)

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       targetURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "running",
			CapabilitiesJSON: `{"surface":"app","transcriptPath":` + mustJSONString(transcriptPath) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI: subURI,
			Driver:     "claude-code",
			Ownership:  "observed",
			Status:     "idle",
			UpdatedAt:  now,
		},
	}); err != nil {
		t.Fatalf("UpsertSessionsBatch: %v", err)
	}

	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:                 "sub-proactive-reply",
		TargetURI:          targetURI,
		SubscriberURI:      subURI,
		TurnScope:          "auto",
		WaitUntil:          "quiescent",
		EventFilter:        "final,blocker,reply",
		IncludeProgress:    false,
		ProgressIntervalMs: 120,
		StallTimeoutMs:     -1,
		Status:             "active",
		CreatedAt:          now,
		ExpiresAtMs:        now + 30_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription: %v", err)
	}

	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- RunSubscriptionWorker(workerCtx, st, mgr, sub.ID)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	// Seed a watch-channel message from target -> subscriber: MUST NEVER trigger peer_reply!
	if _, err := st.SendMessageIdempotent(ctx, &store.Message{
		ID:        "msg-watch-loop-guard",
		FromURI:   targetURI,
		ToURI:     subURI,
		Channel:   "watch",
		Body:      "[LAP Lifecycle] synthetic watch notification",
		CreatedAt: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("SendMessageIdempotent watch: %v", err)
	}

	time.Sleep(250 * time.Millisecond)
	if got := countMessagesWithSubstring(ctx, st, subURI, "event=peer_reply"); got != 0 {
		t.Fatalf("watch-channel message must never trigger peer_reply, got %d", got)
	}

	// Send a direct peer reply from target -> subscriber (undelivered).
	if _, err := st.SendMessageIdempotent(ctx, &store.Message{
		ID:        "msg-direct-reply-1",
		FromURI:   targetURI,
		ToURI:     subURI,
		Channel:   "direct",
		Body:      "Found root cause in lock ordering; applying patch now.",
		CreatedAt: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("SendMessageIdempotent direct: %v", err)
	}

	waitForCondition(t, 3*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, subURI, "event=peer_reply") == 1
	}, "peer_reply notification for direct message")

	// Wait multiple patrol cycles: the watch notification written by peer_reply MUST NOT cause a feedback loop!
	time.Sleep(350 * time.Millisecond)
	if got := countMessagesWithSubstring(ctx, st, subURI, "event=peer_reply"); got != 1 {
		t.Fatalf("expected exactly 1 peer_reply notification (zero feedback loop), got %d", got)
	}

	reloaded, err := st.GetSubscription(ctx, sub.ID)
	if err != nil {
		t.Fatalf("GetSubscription: %v", err)
	}
	if reloaded.LastReplyMsgID != "msg-direct-reply-1" {
		t.Fatalf("expected LastReplyMsgID=msg-direct-reply-1, got %q", reloaded.LastReplyMsgID)
	}
}

// 4. Stall patrol exponential backoff, cap at 3 alerts, and clean reset when new bytes arrive.
func TestProactiveWatch_StallPatrolBackoffAndReset(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	targetURI := "lap://antigravity/proactive-stall-1"
	subURI := "lap://claude-code/observer-stall"
	transcriptPath := filepath.Join(tmp, "stall-transcript.jsonl")

	appendLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":1,"content":"Run long build"}`)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":2,"status":"RUNNING","tool_calls":[{"name":"run_command"}]}`)

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       targetURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "running",
			CapabilitiesJSON: `{"surface":"app","transcriptPath":` + mustJSONString(transcriptPath) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI: subURI,
			Driver:     "claude-code",
			Ownership:  "observed",
			Status:     "idle",
			UpdatedAt:  now,
		},
	}); err != nil {
		t.Fatalf("UpsertSessionsBatch: %v", err)
	}

	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:                 "sub-proactive-stall",
		TargetURI:          targetURI,
		SubscriberURI:      subURI,
		TurnScope:          "auto",
		WaitUntil:          "quiescent",
		EventFilter:        "final,blocker,stall",
		IncludeProgress:    false,
		ProgressIntervalMs: -1,
		StallTimeoutMs:     120, // 120ms, 240ms, 480ms backoff windows
		Status:             "active",
		ExpiresAtMs:        now + 30_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription: %v", err)
	}

	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- RunSubscriptionWorker(workerCtx, st, mgr, sub.ID)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	// Wait for all 3 capped stall alerts (120ms, 240ms, 480ms).
	waitForCondition(t, 4*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, subURI, "event=stall_detected") == 3
	}, "3 capped stall_detected alerts")

	// Wait extra time beyond 4x window to verify alerts are strictly capped at 3.
	time.Sleep(400 * time.Millisecond)
	if got := countMessagesWithSubstring(ctx, st, subURI, "event=stall_detected"); got != 3 {
		t.Fatalf("expected stall alerts capped at 3, got %d", got)
	}

	reloaded, err := st.GetSubscription(ctx, sub.ID)
	if err != nil {
		t.Fatalf("GetSubscription: %v", err)
	}
	if reloaded.StallAlertCount != 3 {
		t.Fatalf("expected StallAlertCount=3, got %d", reloaded.StallAlertCount)
	}

	// Append new bytes to transcript -> activity tracker must reset StallAlertCount back to 0!
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":3,"status":"RUNNING","tool_calls":[{"name":"read_file"}]}`)
	waitForCondition(t, 3*time.Second, func() bool {
		s, gErr := st.GetSubscription(ctx, sub.ID)
		return gErr == nil && s.StallAlertCount < 3
	}, "stall alert count reset after new transcript bytes")
}

// 5. ObservationMode: Managed .sock PeerHost reports "native_push" vs external JSONL "polled_degraded".
func TestProactiveWatch_ObservationModeNativePushVsPolledDegraded(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	// 1. Managed live PeerHost over .sock -> observationMode = "native_push".
	spawnRes, err := mgr.StartHostedSession(ctx, runtime.SpawnRequest{
		Driver: "mock",
		Role:   "obs-native",
		Cwd:    tmp,
	})
	if err != nil {
		t.Fatalf("StartHostedSession: %v", err)
	}
	managedSnap, err := ProbeSessionTurnState(ctx, st, mgr, spawnRes.SessionURI)
	if err != nil {
		t.Fatalf("ProbeSessionTurnState managed: %v", err)
	}
	if managedSnap.ObservationMode != "native_push" || managedSnap.Evidence.ObservationMode != "native_push" {
		t.Fatalf("expected native_push for live PeerHost .sock, got snap=%q evidence=%q",
			managedSnap.ObservationMode, managedSnap.Evidence.ObservationMode)
	}

	// 2. External raw JSONL session -> observationMode = "polled_degraded".
	extURI := "lap://antigravity/obs-external-1"
	transcriptPath := filepath.Join(tmp, "external-obs.jsonl")
	appendLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":1,"content":"Hello"}`)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":2,"status":"DONE","content":"Hi there"}`)

	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       extURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"app","transcriptPath":` + mustJSONString(transcriptPath) + `}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatalf("UpsertSession external: %v", err)
	}

	extSnap, err := ProbeSessionTurnState(ctx, st, mgr, extURI)
	if err != nil {
		t.Fatalf("ProbeSessionTurnState external: %v", err)
	}
	if extSnap.ObservationMode != "polled_degraded" || extSnap.Evidence.ObservationMode != "polled_degraded" {
		t.Fatalf("expected polled_degraded for external JSONL session, got snap=%q evidence=%q",
			extSnap.ObservationMode, extSnap.Evidence.ObservationMode)
	}
}

// 6. Real dogfood 98ad5331 regression: foreign quoted background task text in a DONE command output
// must not pollute activeBgTasks; once step:288/#19 completes and session stops, continuous subscription
// stays active with ZERO stall_detected alerts, and resumes active patrol if a new Turn #3 later starts.
func TestProactiveWatch_Real98ad5331StoppedSessionNoStallWhileSubscriptionRemainsActive(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	targetURI := "lap://antigravity/98ad5331-stall-reg"
	subURI := "lap://claude-code/codex-observer-98ad5331"
	transcriptPath := filepath.Join(tmp, "98ad5331-transcript.jsonl")

	// Turn 1: Synchronous DONE command output quoting another session's background task header.
	appendLine(t, transcriptPath, `{"step_index":89,"type":"USER_INPUT","status":"DONE","content":"Inspect peer session"}`)
	appendLine(t, transcriptPath, `{"step_index":90,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command","args":{"CommandLine":"tail -n 20 peer.jsonl"}}]}`)
	appendLine(t, transcriptPath, `{"step_index":91,"type":"GENERIC","status":"DONE","content":"Created At: 2026-12-06T10:19:53Z\nCompleted At: 2026-12-06T10:19:59Z\nCommand exited with code 0.\n\nCommand output:\nTool is running as a background task with task id: 90e81124-foreign/task-1980\nTask Description: gh run watch"}`)
	appendLine(t, transcriptPath, `{"step_index":92,"type":"PLANNER_RESPONSE","status":"DONE","content":"Checked peer transcript."}`)

	// Turn 2 (step:274 -> step:289): Own background task task-280 starts, finishes, and final reply completes.
	appendLine(t, transcriptPath, `{"step_index":274,"type":"USER_INPUT","status":"DONE","content":"Run version domain verification"}`)
	appendLine(t, transcriptPath, `{"step_index":280,"type":"GENERIC","status":"RUNNING","content":"Created At: 2026-12-06T11:02:01Z\nTool is running as a background task with task id: 98ad5331-stall-reg/task-280\nTask Description: pytest tests/harness/test_version_domains.py"}`)
	appendLine(t, transcriptPath, `{"step_index":287,"type":"PLANNER_RESPONSE","status":"DONE","content":"Waiting for task-280 to finish."}`)
	appendLine(t, transcriptPath, `{"step_index":288,"type":"SYSTEM_MESSAGE","status":"DONE","content":"<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-06T11:05:50Z sender=98ad5331-stall-reg/task-280 priority=MESSAGE_PRIORITY_HIGH content=Task id \"98ad5331-stall-reg/task-280\" finished with result: Command exited with code 0.\n</SYSTEM_MESSAGE>"}`)
	appendLine(t, transcriptPath, `{"step_index":289,"type":"PLANNER_RESPONSE","status":"DONE","content":"后台 test_version_domains.py 校验（task-280）已结束，45 项测试全部通过。"}`)

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       targetURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "stopped",
			CapabilitiesJSON: `{"lifecycleState":"terminal","statusSource":"antigravity_db_idle","surface":"app","transcriptPath":` + mustJSONString(transcriptPath) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI: subURI,
			Driver:     "claude-code",
			Ownership:  "observed",
			Status:     "idle",
			UpdatedAt:  now,
		},
	}); err != nil {
		t.Fatalf("UpsertSessionsBatch: %v", err)
	}

	// Probe directly first: foreign quoted task must not pollute activeBgTasks or WorkPending.
	snap, err := ProbeSessionTurnState(ctx, st, mgr, targetURI)
	if err != nil {
		t.Fatalf("ProbeSessionTurnState: %v", err)
	}
	if snap.WorkPending {
		t.Fatalf("expected WorkPending=false on stopped 98ad5331 session after task-280 finished, got %+v", snap)
	}
	if snap.TurnState != "completed" || snap.EndReason != "planner_turn_done" {
		t.Fatalf("expected TurnState=completed EndReason=planner_turn_done, got state=%q reason=%q", snap.TurnState, snap.EndReason)
	}

	// Start continuous subscription with short StallTimeoutMs (80ms -> 1x/2x/4x = 80/160/320ms).
	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:                 "sub-98ad5331-reg",
		TargetURI:          targetURI,
		SubscriberURI:      subURI,
		TurnScope:          "current",
		WaitUntil:          "quiescent",
		Once:               false,
		IncludeProgress:    true,
		ProgressIntervalMs: 120,
		StallTimeoutMs:     80,
		Status:             "active",
		ExpiresAtMs:        now + 30_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription: %v", err)
	}

	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- RunSubscriptionWorker(workerCtx, st, mgr, sub.ID)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	// Expect the single quiescent completion notification for step:288/#3.
	waitForCondition(t, 3*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, subURI, "event=turn_quiescent") == 1
	}, "turn_quiescent for completed stopped 98ad5331 session")

	// Wait >750ms (>9x StallTimeoutMs) at unchanged offset: ZERO stall_detected alerts may fire!
	time.Sleep(750 * time.Millisecond)
	if got := countMessagesWithSubstring(ctx, st, subURI, "event=stall_detected"); got != 0 {
		msgs, _ := st.ListMessages(ctx, subURI, true, "", 50)
		t.Fatalf("expected 0 stall_detected messages on stopped session, got %d: %+v", got, msgs)
	}
	events, err := st.ListLifecycleEvents(ctx, targetURI, 0, 100)
	if err != nil {
		t.Fatalf("ListLifecycleEvents: %v", err)
	}
	for _, ev := range events {
		if ev.Kind == "stall_detected" {
			t.Fatalf("expected 0 stall_detected lifecycle_events on stopped session, found %+v", ev)
		}
	}

	// Continuous subscription MUST remain active while waiting for any future turn.
	reloaded, err := st.GetSubscription(ctx, sub.ID)
	if err != nil {
		t.Fatalf("GetSubscription: %v", err)
	}
	if reloaded.Status != "active" {
		t.Fatalf("expected continuous subscription to remain active after stopped turn, got %q", reloaded.Status)
	}

	// Now resume the session with a brand-new Turn #4 that genuinely stalls mid-command.
	appendLine(t, transcriptPath, `{"step_index":300,"type":"USER_INPUT","status":"DONE","content":"Build binary"}`)
	appendLine(t, transcriptPath, `{"step_index":301,"type":"PLANNER_RESPONSE","status":"RUNNING","tool_calls":[{"name":"run_command","args":{"CommandLine":"make build"}}]}`)
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       targetURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "running",
		CapabilitiesJSON: `{"lifecycleState":"running","surface":"app","transcriptPath":` + mustJSONString(transcriptPath) + `}`,
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("UpsertSession running: %v", err)
	}

	waitForCondition(t, 3*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, subURI, "event=stall_detected") >= 1
	}, "stall_detected when subsequent active Turn #4 genuinely stalls")

	// Finish Turn #4 and verify the same continuous subscription delivers the second turn_quiescent.
	appendLine(t, transcriptPath, `{"step_index":302,"type":"PLANNER_RESPONSE","status":"DONE","content":"Build succeeded."}`)
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       targetURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"lifecycleState":"idle","surface":"app","transcriptPath":` + mustJSONString(transcriptPath) + `}`,
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("UpsertSession idle: %v", err)
	}

	waitForCondition(t, 3*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, subURI, "event=turn_quiescent") == 2
	}, "second turn_quiescent after resumed Turn #4 finishes")
}

// 7. Known background CI / Timer waits (both yielded Timer: 25m like live 186d9328/90e81124 and
// foreground `gh run watch`) must NOT emit false-positive stall_detected alerts, and timer wakeups
// `[Message] ... sender=<task-id>` must cleanly close the timer in activeBgTasks.
func TestProactiveWatch_KnownBackgroundCIAndTimerWaitNoFalseStall(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	// Part A: Yielded schedule timer (Timer: 25m) while session is idle/not_fully_idle.
	timerURI := "lap://antigravity/186d9328-timer-wait"
	subURI := "lap://claude-code/observer-ci-timer"
	timerTranscript := filepath.Join(tmp, "timer-wait.jsonl")

	appendLine(t, timerTranscript, `{"step_index":10,"type":"USER_INPUT","status":"DONE","content":"Soak test deployment"}`)
	appendLine(t, timerTranscript, `{"step_index":11,"type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"schedule","args":{"DurationSeconds":"1500","Prompt":"Run 30m soak check"}}]}`)
	appendLine(t, timerTranscript, `{"step_index":12,"type":"GENERIC","status":"RUNNING","content":"Created At: 2026-12-06T11:19:01Z\nTool is running as a background task with task id: 186d9328-timer-wait/task-12\nTask Description: Timer: 25m, Prompt: Run 30m soak check"}`)
	appendLine(t, timerTranscript, `{"step_index":13,"type":"PLANNER_RESPONSE","status":"DONE","content":"已设置 25 分钟定时，届时复检。"}`)

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       timerURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "idle",
			CapabilitiesJSON: `{"lifecycleState":"idle","surface":"app","transcriptPath":` + mustJSONString(timerTranscript) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI: subURI,
			Driver:     "claude-code",
			Ownership:  "observed",
			Status:     "idle",
			UpdatedAt:  now,
		},
	}); err != nil {
		t.Fatalf("UpsertSessionsBatch timer: %v", err)
	}

	subTimer, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:                 "sub-timer-wait",
		TargetURI:          timerURI,
		SubscriberURI:      subURI,
		TurnScope:          "auto",
		WaitUntil:          "quiescent",
		Once:               false,
		IncludeProgress:    false,
		ProgressIntervalMs: -1,
		StallTimeoutMs:     80,
		Status:             "active",
		ExpiresAtMs:        now + 30_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription timer: %v", err)
	}

	timerCtx, cancelTimer := context.WithCancel(ctx)
	timerDone := make(chan struct{})
	go func() {
		defer close(timerDone)
		_ = RunSubscriptionWorker(timerCtx, st, mgr, subTimer.ID)
	}()
	t.Cleanup(func() {
		cancelTimer()
		<-timerDone
	})

	// Sleep 400ms (5x StallTimeoutMs): must emit 0 premature turn_quiescent AND 0 stall_detected!
	time.Sleep(400 * time.Millisecond)
	if got := countMessagesWithSubstring(ctx, st, subURI, "event=stall_detected"); got != 0 {
		t.Fatalf("expected 0 stall_detected during yielded Timer: 25m wait, got %d", got)
	}
	if got := countMessagesWithSubstring(ctx, st, subURI, "event=turn_quiescent"); got != 0 {
		t.Fatalf("expected 0 premature turn_quiescent while Timer: 25m is pending, got %d", got)
	}

	// Timer fires via `[Message] ... sender=<task-id>` -> must close task-12 in activeBgTasks.
	appendLine(t, timerTranscript, `{"step_index":14,"type":"SYSTEM_MESSAGE","status":"DONE","content":"<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-06T11:44:01Z sender=186d9328-timer-wait/task-12 priority=MESSAGE_PRIORITY_HIGH content=Run 30m soak check\n</SYSTEM_MESSAGE>"}`)
	appendLine(t, timerTranscript, `{"step_index":15,"type":"PLANNER_RESPONSE","status":"DONE","content":"30m soak check passed with 0 errors."}`)

	waitForCondition(t, 3*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, subURI, "event=turn_quiescent") == 1
	}, "turn_quiescent after timer wakeup and final response")

	if got := countMessagesWithSubstring(ctx, st, subURI, "event=stall_detected"); got != 0 {
		t.Fatalf("expected 0 stall_detected across full timer lifecycle, got %d", got)
	}
	cancelTimer()
	<-timerDone

	// Part B: Foreground `gh run watch` while running -> 0 stall_detected; then subsequent non-CI
	// hanging command (`./hang.sh`) DOES trigger stall_detected with a fresh timer.
	ciURI := "lap://antigravity/ci-foreground-wait"
	ciSubURI := "lap://claude-code/observer-ci-fg"
	ciTranscript := filepath.Join(tmp, "ci-fg.jsonl")

	appendLine(t, ciTranscript, `{"step_index":1,"type":"USER_INPUT","status":"DONE","content":"Watch CI run"}`)
	appendLine(t, ciTranscript, `{"step_index":2,"type":"PLANNER_RESPONSE","status":"RUNNING","tool_calls":[{"name":"run_command","args":{"CommandLine":"gh run watch 47642653940 --exit-status"}}]}`)

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       ciURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "running",
			CapabilitiesJSON: `{"lifecycleState":"running","surface":"app","transcriptPath":` + mustJSONString(ciTranscript) + `}`,
			UpdatedAt:        time.Now().UnixMilli(),
		},
		{
			SessionURI: ciSubURI,
			Driver:     "claude-code",
			Ownership:  "observed",
			Status:     "idle",
			UpdatedAt:  time.Now().UnixMilli(),
		},
	}); err != nil {
		t.Fatalf("UpsertSessionsBatch ci: %v", err)
	}

	subCI, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:                 "sub-ci-fg-wait",
		TargetURI:          ciURI,
		SubscriberURI:      ciSubURI,
		TurnScope:          "auto",
		WaitUntil:          "quiescent",
		Once:               false,
		IncludeProgress:    false,
		ProgressIntervalMs: -1,
		StallTimeoutMs:     100,
		Status:             "active",
		ExpiresAtMs:        now + 30_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription ci: %v", err)
	}

	ciCtx, cancelCI := context.WithCancel(ctx)
	ciDone := make(chan error, 1)
	go func() {
		ciDone <- RunSubscriptionWorker(ciCtx, st, mgr, subCI.ID)
	}()
	t.Cleanup(func() {
		cancelCI()
		<-ciDone
	})

	// Wait 400ms (4x StallTimeoutMs) during `gh run watch`: MUST emit 0 stall_detected!
	time.Sleep(400 * time.Millisecond)
	if got := countMessagesWithSubstring(ctx, st, ciSubURI, "event=stall_detected"); got != 0 {
		t.Fatalf("expected 0 stall_detected during foreground gh run watch, got %d", got)
	}

	// Now CI finishes and agent invokes an ordinary non-CI hanging command (`./hang.sh`).
	appendLine(t, ciTranscript, `{"step_index":3,"type":"GENERIC","status":"DONE","content":"Run 47642653940 succeeded"}`)
	appendLine(t, ciTranscript, `{"step_index":4,"type":"PLANNER_RESPONSE","status":"RUNNING","tool_calls":[{"name":"run_command","args":{"CommandLine":"./hang.sh"}}]}`)

	waitForCondition(t, 3*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, ciSubURI, "event=stall_detected") >= 1
	}, "stall_detected after switching from gh run watch to hanging ./hang.sh")
}
