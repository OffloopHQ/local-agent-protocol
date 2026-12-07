package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func isolateExternalHomes(t *testing.T, tmp string) {
	t.Helper()
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-app"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
}

func appendLine(t *testing.T, path, line string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	if _, err := f.WriteString(line + "\n"); err != nil {
		_ = f.Close()
		t.Fatalf("write %s: %v", path, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

func mustJSONString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// 1. 16:29-16:36 Antigravity Subagent Pause + Continuous Multi-Turn Reproduction.
func TestWatchLifecycle_AntigravitySubagentPauseAndContinuousMultiTurn(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	parentURI := "lap://antigravity/parent-1629"
	childURI := "lap://antigravity/child-1629"
	subURI := "lap://claude-code/observer-1"
	transcriptPath := filepath.Join(tmp, "parent-transcript.jsonl")

	// Parent opens Turn 1 and invokes a subagent.
	appendLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":1,"content":"Audit the entire watch subsystem"}`)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":2,"status":"DONE","content":"Delegating to subagent","tool_calls":[{"name":"invoke_subagent"}]}`)

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       parentURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "idle", // parent appears idle while waiting on subagent!
			CapabilitiesJSON: `{"surface":"app","title":"Parent Audit","transcriptPath":` + mustJSONString(transcriptPath) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI:       childURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "running",
			CapabilitiesJSON: `{"surface":"app","title":"Child Worker","isSubagent":true,"parentUri":` + mustJSONString(parentURI) + `}`,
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
		t.Fatalf("seed sessions: %v", err)
	}

	// Probe must detect workPending=true, awaiting_subagents, and active child.
	snap, err := ProbeSessionTurnState(ctx, st, mgr, parentURI)
	if err != nil {
		t.Fatalf("ProbeSessionTurnState: %v", err)
	}
	if snap.Freshness != "fresh" || !snap.WorkPending || snap.EndReason != "awaiting_subagents" || len(snap.ActiveChildren) != 1 || snap.ActiveChildren[0] != childURI {
		t.Fatalf("expected fresh workPending=true awaiting_subagents with child %s, got %+v", childURI, snap)
	}

	// WaitForCompletion(until="quiescent") MUST NOT prematurely fire while child is running!
	prematureRes, err := WaitForCompletion(ctx, st, mgr, WatchOptions{
		SessionURI:   parentURI,
		WaitUntil:    "quiescent",
		Timeout:      120 * time.Millisecond,
		PollInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("WaitForCompletion premature check: %v", err)
	}
	if !prematureRes.TimedOut || !prematureRes.WorkPending || prematureRes.EndReason != "awaiting_subagents" {
		t.Fatalf("expected wait to refuse premature completion during subagent pause, got %+v", prematureRes)
	}

	// Start a continuous subscription watcher (Once=false).
	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:              NewSubscriptionID(),
		DedupKey:        SubscriptionDedupKey(parentURI, subURI, "auto", "quiescent", "", false),
		TargetURI:       parentURI,
		SubscriberURI:   subURI,
		TurnScope:       "auto",
		WaitUntil:       "quiescent",
		BaselineTurnSeq: snap.TurnSeq,
		Once:            false,
		ExpiresAtMs:     time.Now().Add(5 * time.Minute).UnixMilli(),
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription: %v", err)
	}

	workerCtx, cancelWorker := context.WithCancel(ctx)
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		_ = RunSubscriptionWorker(workerCtx, st, mgr, sub.ID)
	}()
	defer func() {
		cancelWorker()
		<-workerDone
	}()

	// Let watcher run briefly while child is still active -> zero notifications!
	time.Sleep(150 * time.Millisecond)
	if msgs, _ := st.InboxMessages(ctx, subURI, 10); len(msgs) != 0 {
		t.Fatalf("expected 0 notifications while subagent is running, got %d", len(msgs))
	}

	// Child finishes, SYSTEM_MESSAGE arrives, and Parent writes Turn 2 final response!
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       childURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"app","title":"Child Worker","isSubagent":true,"parentUri":` + mustJSONString(parentURI) + `}`,
		UpdatedAt:        time.Now().UnixMilli(),
	})
	appendLine(t, transcriptPath, `{"type":"SYSTEM_MESSAGE","step_index":3,"content":"Subagent completed"}`)
	appendLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":4,"content":"Synthesize subagent findings"}`)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":5,"status":"DONE","content":"Final Turn 2 Audit Report: all invariants verified."}`)

	// Wait for Turn 2 notification.
	deadline := time.Now().Add(3 * time.Second)
	var msgs []store.Message
	for time.Now().Before(deadline) {
		msgs, _ = st.InboxMessages(ctx, subURI, 10)
		if len(msgs) >= 1 {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if len(msgs) != 1 {
		t.Fatalf("expected 1 notification for Turn 2 completion, got %d", len(msgs))
	}
	body1 := msgs[0].Body
	if strings.Contains(body1, "finished (idle)") {
		t.Fatalf("notification must NEVER say 'finished (idle)': %s", body1)
	}
	if !strings.Contains(body1, "step:4") || !strings.Contains(body1, "planner_turn_done") || !strings.Contains(body1, "workPending=false") || !strings.Contains(body1, "continuous=true") {
		t.Fatalf("unexpected Turn 2 notification body: %s", body1)
	}

	// Continuous watcher MUST stay active and ALSO catch Turn 3!
	curSub, err := st.GetSubscription(ctx, sub.ID)
	if err != nil || curSub.Status != "active" {
		t.Fatalf("expected continuous subscription to stay active after Turn 2, got %+v err=%v", curSub, err)
	}

	appendLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":6,"content":"Run Turn 3 follow-up"}`)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":7,"status":"DONE","content":"Turn 3 follow-up complete."}`)

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		msgs, _ = st.InboxMessages(ctx, subURI, 10)
		if len(msgs) >= 2 {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if len(msgs) < 2 {
		t.Fatalf("expected continuous watcher to also catch Turn 3, got %d messages", len(msgs))
	}
	if !strings.Contains(msgs[1].Body, "step:6") || !strings.Contains(msgs[1].Body, "Turn 3 follow-up complete.") {
		t.Fatalf("unexpected Turn 3 notification body: %s", msgs[1].Body)
	}
}

// 2. Plan-Mode Handoff Reproduction (exit_plan_mode).
func TestWatchLifecycle_AntigravityPlanModeHandoff(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()

	targetURI := "lap://antigravity/plan-handoff-1"
	transcriptPath := filepath.Join(tmp, "plan-transcript.jsonl")
	appendLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":1,"content":"Plan and implement feature X"}`)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":2,"status":"DONE","content":"Plan ready","tool_calls":[{"name":"exit_plan_mode"}]}`)

	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       targetURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"app","transcriptPath":` + mustJSONString(transcriptPath) + `}`,
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	snap, err := ProbeSessionTurnState(ctx, st, mgr, targetURI)
	if err != nil {
		t.Fatal(err)
	}
	if !snap.WorkPending || snap.EndReason != "plan_mode_handoff" {
		t.Fatalf("expected workPending=true and endReason=plan_mode_handoff, got %+v", snap)
	}

	// Complete the execution turn after 120ms.
	go func() {
		time.Sleep(120 * time.Millisecond)
		appendLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":3,"content":"Execute approved plan"}`)
		appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":4,"status":"DONE","content":"Feature X implemented and verified."}`)
	}()

	res, err := WaitForCompletion(ctx, st, mgr, WatchOptions{
		SessionURI:   targetURI,
		WaitUntil:    "quiescent",
		Timeout:      2 * time.Second,
		PollInterval: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("WaitForCompletion plan handoff: %v", err)
	}
	if res.TimedOut || res.WorkPending || res.ObservedTurnID != "step:3" || res.EndReason != "planner_turn_done" {
		t.Fatalf("expected execution turn step:3 completion after plan handoff, got %+v", res)
	}
	if !strings.Contains(res.LatestOutput, "Feature X implemented") {
		t.Fatalf("unexpected LatestOutput: %q", res.LatestOutput)
	}
}

// 3. Back-to-Back Consecutive Turns (Codex task_started/task_complete).
func TestWatchLifecycle_CodexBackToBackTurnsAndFastNextTurn(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()

	targetURI := "lap://codex/thr-back2back"
	rolloutPath := filepath.Join(tmp, "rollout-b2b.jsonl")
	appendLine(t, rolloutPath, `{"type":"event_msg","payload":{"type":"task_started","turn_id":"T1"}}`)

	// Hold a real OS writer lock matching live Codex thread-writer-locks/<id>.lock.
	lockDir := filepath.Join(tmp, "codex", "thread-writer-locks")
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	lockF, err := os.OpenFile(filepath.Join(lockDir, "thr-back2back.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(lockF.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lockF.Close()
		t.Fatalf("acquire codex writer flock: %v", err)
	}
	t.Cleanup(func() {
		_ = syscall.Flock(int(lockF.Fd()), syscall.LOCK_UN)
		_ = lockF.Close()
	})

	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       targetURI,
		Driver:           "codex",
		Ownership:        "attached",
		Status:           "running",
		CapabilitiesJSON: `{"rolloutPath":` + mustJSONString(rolloutPath) + `}`,
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	// Turn 1 completes and Turn 2 starts immediately in the same moment!
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		time.Sleep(300 * time.Millisecond)
		appendLine(t, rolloutPath, `{"type":"event_msg","payload":{"type":"task_complete","turn_id":"T1","last_agent_message":"Turn 1 exact output"}}`)
		appendLine(t, rolloutPath, `{"type":"event_msg","payload":{"type":"task_started","turn_id":"T2"}}`)
	}()
	t.Cleanup(func() { <-done1 })

	// turnScope="current" MUST return T1's output without hanging on T2!
	resT1, err := WaitForCompletion(ctx, st, mgr, WatchOptions{
		SessionURI:   targetURI,
		TurnScope:    "current",
		WaitUntil:    "quiescent",
		Timeout:      2 * time.Second,
		PollInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("WaitForCompletion T1: %v", err)
	}
	if resT1.TimedOut || resT1.ObservedTurnID != "T1" || resT1.TurnStatus != "completed" || resT1.LatestOutput != "Turn 1 exact output" {
		t.Fatalf("expected T1 output without hanging on T2, got %+v", resT1)
	}

	// Explicit turnId="T1" also returns T1 immediately while T2 is still running.
	resByID, err := WaitForCompletion(ctx, st, mgr, WatchOptions{
		SessionURI:   targetURI,
		TurnID:       "T1",
		Timeout:      500 * time.Millisecond,
		PollInterval: 20 * time.Millisecond,
	})
	if err != nil || resByID.TimedOut || resByID.ObservedTurnID != "T1" || resByID.LatestOutput != "Turn 1 exact output" {
		t.Fatalf("expected explicit TurnID=T1 match, got %+v err=%v", resByID, err)
	}

	// turnScope="next" catches a fast 20ms turn (T3) that starts and completes between polls!
	appendLine(t, rolloutPath, `{"type":"event_msg","payload":{"type":"task_complete","turn_id":"T2","last_agent_message":"Turn 2 done"}}`)
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		time.Sleep(300 * time.Millisecond)
		appendLine(t, rolloutPath, `{"type":"event_msg","payload":{"type":"task_started","turn_id":"T3"}}`)
		time.Sleep(20 * time.Millisecond)
		appendLine(t, rolloutPath, `{"type":"event_msg","payload":{"type":"task_complete","turn_id":"T3","last_agent_message":"Fast 20ms T3 output"}}`)
	}()
	t.Cleanup(func() { <-done2 })

	resNext, err := WaitForCompletion(ctx, st, mgr, WatchOptions{
		SessionURI:   targetURI,
		TurnScope:    "next",
		WaitUntil:    "quiescent",
		Timeout:      2 * time.Second,
		PollInterval: 100 * time.Millisecond, // slower than the 20ms turn!
	})
	if err != nil {
		t.Fatalf("WaitForCompletion next: %v", err)
	}
	if resNext.TimedOut || resNext.ObservedTurnID != "T3" || resNext.LatestOutput != "Fast 20ms T3 output" {
		t.Fatalf("expected turnScope=next to catch fast T3 between polls, got %+v", resNext)
	}
}

// 4. Refresh Failure / Stale DB Refusal.
func TestWatchLifecycle_RefusesStaleDBOnMissingOrUnreadableSource(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()

	// Case A: Missing raw JSONL file while state.db has stale status="idle".
	missingURI := "lap://claude-code/stale-missing"
	missingPath := filepath.Join(tmp, "does-not-exist.jsonl")
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       missingURI,
		Driver:           "claude-code",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"transcriptPath":` + mustJSONString(missingPath) + `}`,
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	resMissing, err := WaitForCompletion(ctx, st, mgr, WatchOptions{
		SessionURI:   missingURI,
		Timeout:      120 * time.Millisecond,
		PollInterval: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("WaitForCompletion missing: %v", err)
	}
	if !resMissing.TimedOut || resMissing.EvidenceFreshness != "source_missing" || resMissing.TurnStatus != "unknown" {
		t.Fatalf("expected timedOut=true, source_missing, turnStatus=unknown, got %+v", resMissing)
	}

	// Case B: Unreadable raw file (chmod 0000) while state.db has stale status="idle".
	unreadableURI := "lap://codex/stale-unreadable"
	unreadablePath := filepath.Join(tmp, "unreadable.jsonl")
	if err := os.WriteFile(unreadablePath, []byte(`{"type":"event_msg","payload":{"type":"task_complete","turn_id":"T1"}}`+"\n"), 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(unreadablePath, 0o600) })

	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       unreadableURI,
		Driver:           "codex",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"rolloutPath":` + mustJSONString(unreadablePath) + `}`,
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	resUnreadable, err := WaitForCompletion(ctx, st, mgr, WatchOptions{
		SessionURI:   unreadableURI,
		Timeout:      120 * time.Millisecond,
		PollInterval: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("WaitForCompletion unreadable: %v", err)
	}
	if !resUnreadable.TimedOut || resUnreadable.EvidenceFreshness != "refresh_failed" || resUnreadable.RefreshError == "" {
		t.Fatalf("expected timedOut=true, refresh_failed, non-empty refreshError, got %+v", resUnreadable)
	}
}

// 5. Failure, Interruption & Managed Peer Crash.
func TestWatchLifecycle_FailureInterruptionAndManagedPeerCrash(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	// 5a. Claude error turn -> turnStatus="failed", NEVER "completed".
	claudeURI := "lap://claude-code/claude-err-1"
	claudePath := filepath.Join(tmp, "claude-err.jsonl")
	appendLine(t, claudePath, `{"type":"user","uuid":"u1","message":{"role":"user","content":"Run migration"}}`)
	appendLine(t, claudePath, `{"type":"error","uuid":"e1","error":"API rate limit exceeded"}`)
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       claudeURI,
		Driver:           "claude-code",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"transcriptPath":` + mustJSONString(claudePath) + `}`,
		UpdatedAt:        now,
	})
	resClaude, err := WaitForCompletion(ctx, st, mgr, WatchOptions{SessionURI: claudeURI, Timeout: 500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if resClaude.TimedOut || resClaude.TurnStatus != "failed" || resClaude.EventKind != "turn_failed" || resClaude.EndReason != "turn_error" {
		t.Fatalf("expected failed claude turn, got %+v", resClaude)
	}

	// 5b. Codex task_aborted -> turnStatus="interrupted".
	codexURI := "lap://codex/codex-abort-1"
	codexPath := filepath.Join(tmp, "codex-abort.jsonl")
	appendLine(t, codexPath, `{"type":"event_msg","payload":{"type":"task_started","turn_id":"T-abort"}}`)
	appendLine(t, codexPath, `{"type":"event_msg","payload":{"type":"task_aborted","turn_id":"T-abort"}}`)
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       codexURI,
		Driver:           "codex",
		Ownership:        "attached",
		Status:           "idle",
		CapabilitiesJSON: `{"rolloutPath":` + mustJSONString(codexPath) + `}`,
		UpdatedAt:        now,
	})
	resCodex, err := WaitForCompletion(ctx, st, mgr, WatchOptions{SessionURI: codexURI, Timeout: 500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if resCodex.TimedOut || resCodex.TurnStatus != "interrupted" || resCodex.EventKind != "turn_interrupted" {
		t.Fatalf("expected interrupted codex turn, got %+v", resCodex)
	}

	// 5c. Managed .sock SIGKILL crash -> turnStatus="crashed", endReason="process_crashed".
	// Spawn a short-lived dummy process, SIGKILL it, and point a managed session with a dead .sock at its PID.
	cmd := exec.Command("sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start dummy sleep: %v", err)
	}
	deadPID := cmd.Process.Pid
	_ = cmd.Process.Signal(syscall.SIGKILL)
	_ = cmd.Wait()

	crashedURI := "lap://mock/crashed-peer-1"
	deadSock := filepath.Join(tmp, "dead-peer.sock")
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI: crashedURI,
		Driver:     "mock",
		Ownership:  "managed",
		Status:     "running",
		PID:        deadPID,
		SocketPath: deadSock,
		UpdatedAt:  now,
	})
	resCrash, err := WaitForCompletion(ctx, st, mgr, WatchOptions{SessionURI: crashedURI, Timeout: 500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if resCrash.TimedOut || resCrash.TurnStatus != "crashed" || resCrash.EventKind != "session_crashed" || resCrash.EndReason != "process_crashed" {
		t.Fatalf("expected crashed managed peer, got %+v", resCrash)
	}
}

// 6. Zero-Daemon Crash Recovery, Idempotency, Replay/Ack, Cancel & Timeout.
func TestWatchLifecycle_ZeroDaemonRecoveryIdempotencyReplayAckCancelTimeout(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	targetURI := "lap://codex/thr-recovery"
	subURI := "lap://claude-code/rec-subscriber"
	rolloutPath := filepath.Join(tmp, "rollout-rec.jsonl")
	appendLine(t, rolloutPath, `{"type":"event_msg","payload":{"type":"task_started","turn_id":"T1"}}`)

	_ = st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       targetURI,
			Driver:           "codex",
			Ownership:        "attached",
			Status:           "running",
			CapabilitiesJSON: `{"rolloutPath":` + mustJSONString(rolloutPath) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI: subURI,
			Driver:     "claude-code",
			Ownership:  "observed",
			Status:     "idle",
			UpdatedAt:  now,
		},
	})

	// Create a one-shot subscription whose watcher PID is dead and lease is expired.
	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:              NewSubscriptionID(),
		TargetURI:       targetURI,
		SubscriberURI:   subURI,
		TurnScope:       "auto",
		WaitUntil:       "quiescent",
		Once:            true,
		WatcherPID:      999999,
		LeaseUntilMs:    now - 5000,
		ExpiresAtMs:     now + 60_000,
		BaselineTurnSeq: 1,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Target completes while watcher is dead.
	appendLine(t, rolloutPath, `{"type":"event_msg","payload":{"type":"task_complete","turn_id":"T1","last_agent_message":"Recovered completion output"}}`)

	// First ReconcileSubscriptions MUST deliver exactly once.
	n1 := ReconcileSubscriptions(ctx, st, mgr, nil)
	if n1 != 1 {
		t.Fatalf("expected 1 reconciled subscription, got %d", n1)
	}
	msgs, err := st.InboxMessages(ctx, subURI, 10)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("expected exactly 1 delivered message, got %d err=%v", len(msgs), err)
	}

	// Second ReconcileSubscriptions MUST produce 0 duplicates!
	n2 := ReconcileSubscriptions(ctx, st, mgr, nil)
	if n2 != 0 {
		t.Fatalf("expected 0 reconciled on second pass, got %d", n2)
	}
	msgsAfter, _ := st.InboxMessages(ctx, subURI, 10)
	if len(msgsAfter) != 1 {
		t.Fatalf("expected still exactly 1 message (0 duplicates), got %d", len(msgsAfter))
	}

	// Replay lifecycle_events via afterEventSeq and ack subscription.
	events, err := st.ListLifecycleEvents(ctx, targetURI, 0, 50)
	if err != nil || len(events) == 0 {
		t.Fatalf("expected recorded lifecycle events, got %+v err=%v", events, err)
	}
	lastSeq := events[len(events)-1].Seq
	ackedSub, err := st.AckSubscription(ctx, sub.ID, lastSeq)
	if err != nil {
		t.Fatalf("AckSubscription: %v", err)
	}
	if ackedSub.Status != "acked" || ackedSub.AckedEventSeq != lastSeq {
		t.Fatalf("expected status=acked and ackedEventSeq=%d, got %+v", lastSeq, ackedSub)
	}
	allMsgs, err := st.ListMessages(ctx, subURI, true, ackedSub.NotificationMsgID, 1)
	if err != nil || len(allMsgs) != 1 || allMsgs[0].AckedAt == nil {
		t.Fatalf("expected notification message acked_at != NULL, got %+v err=%v", allMsgs, err)
	}

	// Cancel suppresses future notifications.
	subCancel, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:            NewSubscriptionID(),
		TargetURI:     targetURI,
		SubscriberURI: subURI,
		TurnScope:     "next",
		WaitUntil:     "quiescent",
		Once:          false,
		ExpiresAtMs:   now + 60_000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CancelSubscription(ctx, subCancel.ID); err != nil {
		t.Fatal(err)
	}
	appendLine(t, rolloutPath, `{"type":"event_msg","payload":{"type":"task_started","turn_id":"T2"}}`)
	appendLine(t, rolloutPath, `{"type":"event_msg","payload":{"type":"task_complete","turn_id":"T2","last_agent_message":"Should not notify"}}`)
	_ = RunSubscriptionWorker(ctx, st, mgr, subCancel.ID)
	unreadAfterCancel, _ := st.InboxMessages(ctx, subURI, 10)
	if len(unreadAfterCancel) != 0 {
		t.Fatalf("expected 0 notifications after cancel, got %d", len(unreadAfterCancel))
	}

	// Expired subscription transitions to timed_out.
	runningURI := "lap://codex/thr-expiring"
	expRollout := filepath.Join(tmp, "rollout-exp.jsonl")
	appendLine(t, expRollout, `{"type":"event_msg","payload":{"type":"task_started","turn_id":"T-exp"}}`)
	expLockDir := filepath.Join(tmp, "codex", "thread-writer-locks")
	if err := os.MkdirAll(expLockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	expLockF, err := os.OpenFile(filepath.Join(expLockDir, "thr-expiring.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(expLockF.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = expLockF.Close()
		t.Fatalf("acquire codex writer flock: %v", err)
	}
	t.Cleanup(func() {
		_ = syscall.Flock(int(expLockF.Fd()), syscall.LOCK_UN)
		_ = expLockF.Close()
	})
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       runningURI,
		Driver:           "codex",
		Ownership:        "attached",
		Status:           "running",
		CapabilitiesJSON: `{"rolloutPath":` + mustJSONString(expRollout) + `}`,
		UpdatedAt:        now,
	})
	subExp, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:            NewSubscriptionID(),
		TargetURI:     runningURI,
		SubscriberURI: subURI,
		TurnScope:     "auto",
		WaitUntil:     "quiescent",
		Once:          true,
		WatcherPID:    999999,
		LeaseUntilMs:  now - 5000,
		ExpiresAtMs:   now - 1000, // already expired!
	})
	if err != nil {
		t.Fatal(err)
	}
	ReconcileSubscriptions(ctx, st, mgr, nil)
	gotExp, err := st.GetSubscription(ctx, subExp.ID)
	if err != nil || gotExp.Status != "timed_out" {
		t.Fatalf("expected expired subscription to transition to timed_out, got %+v err=%v", gotExp, err)
	}
}

// 7. Honest Wakeup vs Mailbox + Claude hook-check + Antigravity App capability + Codex warning.
func TestWatchLifecycle_HonestWakeupVsMailboxAndClaudeHookCheck(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	// 7a. Antigravity App reports wakeupCapability="none", canWakeFromIdle=false.
	agyApp := store.Session{
		SessionURI:       "lap://antigravity/app-honest-1",
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"app"}`,
		UpdatedAt:        now,
	}
	agySum := store.SummarizeSession(agyApp)
	if agySum.WakeupCapability != "none" || agySum.CanWakeFromIdle {
		t.Fatalf("expected Antigravity App wakeupCapability='none' and canWakeFromIdle=false, got %+v", agySum)
	}

	// 7b. Mailbox delivery reports wakeupTriggered=false, deliveryState="queued_unread".
	claudeSessID := "claude-hook-honest-1"
	claudeURI := "lap://claude-code/" + claudeSessID
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI: claudeURI,
		Driver:     "claude-code",
		Ownership:  "observed",
		Status:     "idle",
		UpdatedAt:  now,
	})
	watchRes := &WatchResult{
		Session:           store.SessionSummary{SessionURI: "lap://codex/target-1", Status: "idle"},
		ObservedTurnID:    "T1",
		TurnSeq:           1,
		TurnStatus:        "completed",
		EndReason:         "codex_task_complete",
		EvidenceFreshness: "fresh",
		LatestOutput:      "Done honestly",
	}
	rep, err := DeliverWatchNotificationForSub(ctx, st, mgr, watchRes, claudeURI, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	if rep.DeliveryChannel != "queued_mailbox" || rep.DeliveryState != "queued_unread" || rep.WakeupTriggered {
		t.Fatalf("expected honest queued_mailbox/queued_unread/wakeupTriggered=false, got %+v", rep)
	}

	// 7c. Claude hook-check transitions queued_unread -> delivered_unacked (never faking read_acked),
	// and explicit AckMessages transitions delivered_unacked -> read_acked!
	var hookOut bytes.Buffer
	hookIn := strings.NewReader(`{"session_id":"` + claudeSessID + `","cwd":"` + tmp + `","hook_event_name":"UserPromptSubmit"}`)
	if err := runtime.HandleHookCheck(ctx, st, hookIn, &hookOut); err != nil {
		t.Fatalf("HandleHookCheck: %v", err)
	}
	if !strings.Contains(hookOut.String(), "Done honestly") {
		t.Fatalf("expected hook output to inject notification, got %s", hookOut.String())
	}
	msgs, err := st.ListMessages(ctx, claudeURI, true, rep.MessageID, 1)
	if err != nil || len(msgs) != 1 || msgs[0].DeliveredAt == nil || msgs[0].AckedAt != nil {
		t.Fatalf("expected Claude hook-check to mark delivered_unacked (delivered_at!=nil, acked_at==nil), got %+v err=%v", msgs, err)
	}
	if _, err := st.AckMessages(ctx, []string{rep.MessageID}); err != nil {
		t.Fatalf("AckMessages: %v", err)
	}
	msgsAfterAck, err := st.ListMessages(ctx, claudeURI, true, rep.MessageID, 1)
	if err != nil || len(msgsAfterAck) != 1 || msgsAfterAck[0].AckedAt == nil {
		t.Fatalf("expected explicit AckMessages to transition to read_acked, got %+v err=%v", msgsAfterAck, err)
	}

	// 7d. Codex queue warning -> codex_queued_only, wakeupTriggered=false, deliveryState="queued_unread".
	mockBinDir := filepath.Join(tmp, "bin-warn")
	_ = os.MkdirAll(mockBinDir, 0o755)
	mockCodex := filepath.Join(mockBinDir, "codex")
	_ = os.WriteFile(mockCodex, []byte("#!/bin/sh\necho \"warning: failed to resume thread; daemon not running\"\nexit 0\n"), 0o755)
	t.Setenv("PATH", mockBinDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	codexRep, err := DeliverWatchNotificationForSub(ctx, st, mgr, watchRes, "lap://codex/thr-warn-1", nil, 2)
	if err != nil {
		t.Fatal(err)
	}
	if codexRep.DeliveryChannel != "codex_queued_only" || codexRep.DeliveryState != "queued_unread" || codexRep.WakeupTriggered || codexRep.Warning == "" {
		t.Fatalf("expected codex_queued_only with wakeupTriggered=false and warning, got %+v", codexRep)
	}
}

// 8. Real Antigravity 74626602 Trace Regression (msg-45f7521d84ac65eb):
// Verifies:
// - Background task pause (step 2009->2010 "正在等待 GitHub Actions") marks WorkPending=true (awaiting_background_tasks) and does NOT trigger premature turn_quiescent.
// - Reactive SYSTEM_MESSAGE wakeup (step 2011->2012) opens a NEW immutable TurnSeq (never reopening a terminal turn back to running).
// - Final quiescent response (step 2016->2019) delivers EXACTLY ONE turn_quiescent notification whose body/event/subscription fields match 1:1.
// - Subsequent idle -> stopped inactivity aging emits ZERO duplicate completion notifications.
// - Mid-turn session_stopped emits consistent event=session_stopped / status=stopped / reason=session_stopped across lifecycle_events, subscription, and notification body.
// - Repeated idempotent polls keep lifecycle_events.seq dense (no AUTOINCREMENT gaps).
func TestWatchLifecycle_RealAntigravityTraceStep1917To2019Regression(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	targetURI := "lap://antigravity/74626602-trace-reg"
	subURI := "lap://claude-code/codex-verifier"
	transcriptPath := filepath.Join(tmp, "74626602-transcript.jsonl")

	// Phase 1: Turn 1 (step:1917) runs a background CI command (task-2009) and outputs interim status (step:2010).
	appendLine(t, transcriptPath, `{"step_index":1917,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"Follow up LAP indexing fix"}`)
	appendLine(t, transcriptPath, `{"step_index":2008,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command"}]}`)
	appendLine(t, transcriptPath, `{"step_index":2009,"source":"MODEL","type":"GENERIC","status":"RUNNING","content":"Created At: 2026-12-06T08:52:20Z\nTool is running as a background task with task id: 74626602/task-2009\nTask Description: gh run watch"}`)
	appendLine(t, transcriptPath, `{"step_index":2010,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"foundation 复验全绿，正在等待 GitHub Actions 4-job CI 矩阵完成。"}`)

	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       targetURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"app","transcriptPath":` + mustJSONString(transcriptPath) + `}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatal(err)
	}

	// Probe multiple times at Phase 1: must stay WorkPending=true (awaiting_background_tasks) & dense seq.
	for i := 0; i < 10; i++ {
		snap1, err := ProbeSessionTurnState(ctx, st, mgr, targetURI)
		if err != nil {
			t.Fatalf("probe phase 1: %v", err)
		}
		if !snap1.WorkPending || snap1.EndReason != "awaiting_background_tasks" {
			t.Fatalf("expected WorkPending=true awaiting_background_tasks at step 2010, got %+v", snap1)
		}
	}

	// Register continuous quiescent subscription during Phase 1.
	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:            NewSubscriptionID(),
		TargetURI:     targetURI,
		SubscriberURI: subURI,
		TurnScope:     "auto",
		WaitUntil:     "quiescent",
		Once:          false,
		ExpiresAtMs:   now + 30_000,
	})
	if err != nil {
		t.Fatal(err)
	}

	workerCtx, cancelWorker := context.WithCancel(ctx)
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		_ = RunSubscriptionWorker(workerCtx, st, mgr, sub.ID)
	}()
	t.Cleanup(func() {
		cancelWorker()
		<-workerDone
	})

	// Wait briefly: NO premature notification should be sent while task-2009 is running!
	time.Sleep(220 * time.Millisecond)
	if msgs, _ := st.InboxMessages(ctx, subURI, 10); len(msgs) != 0 {
		t.Fatalf("expected 0 notifications while background task-2009 is still running, got %d: %+v", len(msgs), msgs)
	}

	// Phase 2: Reactive SYSTEM_MESSAGE wakeup ("still running") + follow-up tool call (step 2011..2012).
	// MUST open Turn #2 (step:2011), NEVER mutate closed Turn #1 (step:1917) back to running!
	appendLine(t, transcriptPath, `{"step_index":2011,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","content":"[Message] sender=74626602/task-2009 content=Background command is still running after 360s"}`)
	appendLine(t, transcriptPath, `{"step_index":2012,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command"}]}`)
	appendLine(t, transcriptPath, `{"step_index":2013,"source":"MODEL","type":"GENERIC","status":"DONE","content":"gh run view success"}`)

	snap2, err := ProbeSessionTurnState(ctx, st, mgr, targetURI)
	if err != nil {
		t.Fatalf("probe phase 2: %v", err)
	}
	if len(snap2.Turns) != 2 {
		t.Fatalf("expected 2 distinct turns (step:1917 closed + step:2011 running), got %d: %+v", len(snap2.Turns), snap2.Turns)
	}
	if snap2.Turns[0].TurnID != "step:1917" || snap2.Turns[0].Status != "completed" {
		t.Fatalf("turn #1 must remain immutable completed, got %+v", snap2.Turns[0])
	}
	if snap2.Turns[1].TurnID != "step:2011" || snap2.Turns[1].Status != "running" {
		t.Fatalf("turn #2 must be new running turn step:2011, got %+v", snap2.Turns[1])
	}

	// Phase 3: task-2009 finishes (step 2016) and final PLANNER_RESPONSE completes (step 2019),
	// while observed session status also transitions idle -> stopped!
	appendLine(t, transcriptPath, `{"step_index":2016,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","content":"[Message] sender=74626602/task-2009 content=Task id \"74626602/task-2009\" finished with result: success"}`)
	appendLine(t, transcriptPath, `{"step_index":2019,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"已完成 LAP indexer 修复并推送。"}`)
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       targetURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "stopped",
		CapabilitiesJSON: `{"surface":"app","transcriptPath":` + mustJSONString(transcriptPath) + `}`,
		UpdatedAt:        time.Now().UnixMilli(),
	})

	// Wait for the single turn_quiescent notification.
	var msgs []store.Message
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		msgs, _ = st.InboxMessages(ctx, subURI, 10)
		if len(msgs) >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(msgs) != 1 {
		t.Fatalf("expected 1 quiescent notification after step 2019, got %d: %+v", len(msgs), msgs)
	}

	// Wait another 350ms to verify ZERO duplicate completion/stop notifications fire on idle->stopped!
	time.Sleep(350 * time.Millisecond)
	msgsAfterWait, _ := st.InboxMessages(ctx, subURI, 10)
	if len(msgsAfterWait) != 1 {
		t.Fatalf("expected ZERO duplicate notifications after idle->stopped aging, got %d: %+v", len(msgsAfterWait), msgsAfterWait)
	}

	// Verify 1:1 consistency between notification body, watch_subscriptions, and lifecycle_events!
	gotSub, err := st.GetSubscription(ctx, sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotSub.Status != "active" {
		t.Fatalf("expected continuous external subscription to remain active after idle->stopped, got %s", gotSub.Status)
	}
	if gotSub.ResultTurnID != "step:2011" || gotSub.ResultStatus != "completed" || gotSub.ResultEndReason != "planner_turn_done" {
		t.Fatalf("unexpected subscription result fields: %+v", gotSub)
	}
	if !strings.Contains(msgs[0].Body, "event=turn_quiescent") || !strings.Contains(msgs[0].Body, "observed turn quiescence, not guaranteed overall task completion") {
		t.Fatalf("notification body must explicitly label turn_quiescent vs task completion, got:\n%s", msgs[0].Body)
	}

	events, err := st.ListLifecycleEvents(ctx, targetURI, 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	// Verify dense seqs (no 1 -> 85 -> 523 AUTOINCREMENT burnout!) and exact event match at gotSub.LastEventSeq.
	var matchedEv *store.LifecycleEvent
	for i := range events {
		if events[i].Seq > 20 {
			t.Fatalf("expected dense lifecycle_events.seq (no AUTOINCREMENT burnout), got seq=%d in %+v", events[i].Seq, events)
		}
		if events[i].Seq == gotSub.LastEventSeq {
			matchedEv = &events[i]
		}
	}
	if matchedEv == nil {
		t.Fatalf("subscription LastEventSeq=%d not found in lifecycle_events: %+v", gotSub.LastEventSeq, events)
	}
	if matchedEv.Kind != "turn_quiescent" || matchedEv.Status != "completed" || matchedEv.EndReason != "planner_turn_done" || matchedEv.TurnID != "step:2011" {
		t.Fatalf("persisted lifecycle_event at seq=%d mismatches notification/subscription: %+v", gotSub.LastEventSeq, matchedEv)
	}

	cancelWorker()
	<-workerDone

	// Phase 4: Mid-turn session_stopped consistency (session stops while turn is still running).
	midStopURI := "lap://antigravity/mid-turn-stop"
	midPath := filepath.Join(tmp, "mid-stop.jsonl")
	appendLine(t, midPath, `{"step_index":10,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"Start work"}`)
	appendLine(t, midPath, `{"step_index":11,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command"}]}`)
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       midStopURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "stopped",
		CapabilitiesJSON: `{"surface":"app","transcriptPath":` + mustJSONString(midPath) + `}`,
		UpdatedAt:        time.Now().UnixMilli(),
	})
	midRes, err := WaitForCompletion(ctx, st, mgr, WatchOptions{
		SessionURI:   midStopURI,
		TurnScope:    "auto",
		WaitUntil:    "quiescent",
		Timeout:      500 * time.Millisecond,
		PollInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("mid-turn stop WaitForCompletion: %v", err)
	}
	if midRes.EventKind != "session_stopped" || midRes.TurnStatus != "stopped" || midRes.EndReason != "session_stopped" {
		t.Fatalf("expected consistent session_stopped WatchResult, got %+v", midRes)
	}
	midBody := formatWatchNotificationBody(midRes, nil)
	if !strings.Contains(midBody, "event=session_stopped, status=stopped, reason=session_stopped") {
		t.Fatalf("expected notification body to match session_stopped event 1:1, got:\n%s", midBody)
	}
}
