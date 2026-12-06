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
