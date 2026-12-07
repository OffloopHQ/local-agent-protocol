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

// TestManagedAntigravityLegacyPeerSocketIdleAndLiveTranscriptReconciliation replays the exact
// production trace of lap://antigravity/sess-4130e15a966554ac / sub-9a4eb5d93b6a:
//   - A managed Antigravity PeerHost exposing a legacy/minimal status.get (no lastTurnId/lastTurnStatus,
//     no ev-turn-...-end written by PeerHost) transitions running -> idle.
//   - While running, a new ~/.gemini/antigravity-cli/brain/<uuid>/.../transcript.jsonl appears on disk.
//   - Verifies:
//     1) Mid-turn transcript self-heal upgrades ObservationMode to native_push (peer_uds+antigravity_transcript)
//        and emits turn_progress + direct peer_reply.
//     2) On transition to idle (activeTurnId=""), reconcilePeerTurns + ProbeSessionTurnState +
//        EnsureWatchResultLifecycleEvent persist a durable turn_quiescent lifecycle_events row.
//     3) The delivered watch notification and the durable lifecycle_events row referenced by its seq
//        come from the EXACT same observation (never event=turn_started with sessionStatus=idle!).
//     4) Replay (ListLifecycleEvents) and explicit ACK (AckSubscriptionEvent) succeed cleanly.
func TestManagedAntigravityLegacyPeerSocketIdleAndLiveTranscriptReconciliation(t *testing.T) {
	tmp := t.TempDir()
	cliRoot := filepath.Join(tmp, "antigravity-cli")
	t.Setenv("ANTIGRAVITY_CLI_HOME", cliRoot)
	t.Setenv("LAP_GEMINI_HOME", tmp)

	sockDir, err := os.MkdirTemp("", "lap-p0-*")
	if err != nil {
		t.Fatalf("mkdirtemp sock: %v", err)
	}
	defer func() { _ = os.RemoveAll(sockDir) }()
	sockPath := filepath.Join(sockDir, "sess-4130e15a966554ac.sock")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()
	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	targetURI := "lap://antigravity/sess-4130e15a966554ac"
	subURI := "lap://codex/01a248c9-eeb9-7150-93b8-37c636446164"
	turnID := "turn-3881efbd933b67c0"
	nativeConvID := "a4f5369e-a43c-441a-9af1-f70f73186c8a"

	// Simulate legacy PeerHost status.get (only status + activeTurnId; no lastTurnId/lastTurnStatus/turnSeq).
	var mu sync.Mutex
	peerStatus := "running"
	peerActiveTurn := turnID

	ln, err := rpc.ListenUnix(sockPath, func(_ context.Context, req rpc.Request) (any, *rpc.Error) {
		if req.Method == "status.get" {
			mu.Lock()
			s, active := peerStatus, peerActiveTurn
			mu.Unlock()
			return map[string]any{
				"activeTurnId": active,
				"driver":       "antigravity",
				"ownership":    "managed",
				"pid":          os.Getpid(),
				"sessionUri":   targetURI,
				"socketPath":   sockPath,
				"status":       s,
			}, nil
		}
		return nil, &rpc.Error{Code: -32601, Message: "method not found"}
	})
	if err != nil {
		t.Fatalf("listen legacy peer uds: %v", err)
	}
	defer func() {
		_ = ln.Close()
		_ = os.Remove(sockPath)
	}()

	now := time.Now().UnixMilli()
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       targetURI,
		Driver:           "antigravity",
		Ownership:        "managed",
		Status:           "running",
		SocketPath:       sockPath,
		CapabilitiesJSON: `{"surface":"cli"}`,
		UpdatedAt:        now,
	})
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI: subURI,
		Driver:     "opencode",
		Ownership:  "observed",
		Status:     "idle",
		UpdatedAt:  now,
	})

	// 1. Initial probe before CLI transcript exists -> records turn_started (peer_uds_process_only).
	snap1, err := ProbeSessionTurnState(ctx, st, mgr, targetURI)
	if err != nil {
		t.Fatalf("initial ProbeSessionTurnState: %v", err)
	}
	if snap1.TurnState != "running" || snap1.Evidence.SourceKind != "peer_uds_process_only" {
		t.Fatalf("expected running/peer_uds_process_only initially, got state=%q source=%q", snap1.TurnState, snap1.Evidence.SourceKind)
	}
	lastEvSeq, _ := st.LatestLifecycleEventSeq(ctx, targetURI)
	effScope, baseTurn, baseEv, initTerm, _ := ComputeSubscriptionBaseline(snap1, lastEvSeq, "auto", true)
	if initTerm || baseTurn != 0 {
		t.Fatalf("expected in-flight running turn #1 to get baselineTurn=0, initialTerminal=false; got baseTurn=%d initTerm=%v", baseTurn, initTerm)
	}

	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:                 "sub-9a4eb5d93b6a",
		DedupKey:           SubscriptionDedupKey(targetURI, subURI, "auto", "quiescent", "", false),
		TargetURI:          targetURI,
		SubscriberURI:      subURI,
		TurnScope:          effScope,
		WaitUntil:          "quiescent",
		BaselineTurnSeq:    baseTurn,
		BaselineEventSeq:   baseEv,
		Once:               false,
		IncludeProgress:    true,
		ProgressIntervalMs: 30,
		StallTimeoutMs:     60000,
		ExpiresAtMs:        now + 60_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription: %v", err)
	}

	// Start watcher goroutine.
	watchCtx, cancelWatch := context.WithCancel(ctx)
	watchDone := make(chan error, 1)
	go func() {
		watchDone <- RunSubscriptionWorker(watchCtx, st, mgr, sub.ID)
	}()

	// 2. Mid-turn: CLI transcript appears on disk with a tool milestone + direct peer reply.
	transcriptPath := filepath.Join(cliRoot, "brain", nativeConvID, ".system_generated", "logs", "transcript.jsonl")
	if err := os.MkdirAll(filepath.Dir(transcriptPath), 0o755); err != nil {
		t.Fatalf("mkdir transcript: %v", err)
	}
	midContent := `{"type":"USER_INPUT","step_index":1,"content":"Write final report"}` + "\n" +
		`{"type":"PLANNER_RESPONSE","step_index":2,"status":"DONE","tool_calls":[{"name":"update_focus","args":{"focus":"Writing final report commit c48e308"}}]}` + "\n"
	if err := os.WriteFile(transcriptPath, []byte(midContent), 0o644); err != nil {
		t.Fatalf("write mid transcript: %v", err)
	}
	_ = st.SendMessage(ctx, &store.Message{
		ID:        "msg-peer-reply-1",
		FromURI:   targetURI,
		ToURI:     subURI,
		Body:      "Intermediate reply: final doc committed at c48e308",
		CreatedAt: time.Now().UnixMilli(),
	})

	// Wait for mid-turn self-heal & progress/reply observation.
	deadline := time.Now().Add(4 * time.Second)
	sawProgress := false
	sawReply := false
	for time.Now().Before(deadline) {
		evs, _ := st.ListLifecycleEvents(ctx, targetURI, 0, 50)
		for _, ev := range evs {
			if ev.Kind == "turn_progress" {
				sawProgress = true
			}
			if ev.Kind == "peer_reply" {
				sawReply = true
			}
		}
		if sawProgress && sawReply {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if !sawProgress || !sawReply {
		evs, _ := st.ListLifecycleEvents(ctx, targetURI, 0, 50)
		t.Fatalf("expected mid-turn turn_progress and peer_reply after transcript self-heal; got events=%+v", evs)
	}

	// 3. Turn finishes: append final planner response to transcript and flip legacy PeerHost to idle/empty activeTurnId.
	finalContent := midContent + `{"type":"PLANNER_RESPONSE","step_index":3,"status":"DONE","content":"Final report complete at c48e308."}` + "\n"
	if err := os.WriteFile(transcriptPath, []byte(finalContent), 0o644); err != nil {
		t.Fatalf("write final transcript: %v", err)
	}
	mu.Lock()
	peerStatus = "idle"
	peerActiveTurn = ""
	mu.Unlock()

	// Wait for subscription to record durable turn_quiescent notification!
	var gotSub *store.WatchSubscription
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s, gErr := st.GetSubscription(ctx, sub.ID)
		if gErr == nil && s != nil && s.ResultStatus == "completed" && s.LastEventSeq > lastEvSeq {
			gotSub = s
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	cancelWatch()
	<-watchDone

	if gotSub == nil {
		s, _ := st.GetSubscription(ctx, sub.ID)
		evs, _ := st.ListLifecycleEvents(ctx, targetURI, 0, 50)
		t.Fatalf("expected subscription to record completed/turn_quiescent; sub=%+v events=%+v", s, evs)
	}

	// 4. Verify single-observation atomic consistency between durable lifecycle_events row and notification body!
	evs, err := st.ListLifecycleEvents(ctx, targetURI, 0, 50)
	if err != nil {
		t.Fatalf("ListLifecycleEvents: %v", err)
	}
	var quiescentEv *store.LifecycleEvent
	for i := range evs {
		if evs[i].Seq == gotSub.LastEventSeq {
			quiescentEv = &evs[i]
			break
		}
	}
	if quiescentEv == nil {
		t.Fatalf("missing durable lifecycle_event for subscription LastEventSeq=%d; events=%+v", gotSub.LastEventSeq, evs)
	}
	if quiescentEv.Kind != "turn_quiescent" || quiescentEv.Status != "completed" || quiescentEv.TurnID != turnID {
		t.Fatalf("durable event mismatch: got kind=%q status=%q turnId=%q (want turn_quiescent/completed/%s)", quiescentEv.Kind, quiescentEv.Status, quiescentEv.TurnID, turnID)
	}
	var evMeta ObservationEvidence
	if err := json.Unmarshal([]byte(quiescentEv.EvidenceJSON), &evMeta); err != nil {
		t.Fatalf("unmarshal durable evidence: %v", err)
	}
	if evMeta.SourceKind != "peer_uds+antigravity_transcript" || evMeta.ObservationMode != "native_push" || evMeta.RawOffset <= 0 {
		t.Fatalf("expected upgraded native_push peer_uds+antigravity_transcript evidence in durable event, got %+v", evMeta)
	}

	msgs, err := st.ListMessages(ctx, subURI, true, gotSub.NotificationMsgID, 1)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("expected notification message %q, got %+v err=%v", gotSub.NotificationMsgID, msgs, err)
	}
	body := msgs[0].Body
	if strings.Contains(body, "event=turn_started") || strings.Contains(body, "reached running") {
		t.Fatalf("cross-timestamp bug regressed! notification body claimed turn_started/running on idle session: %s", body)
	}
	if !strings.Contains(body, "event=turn_quiescent") || !strings.Contains(body, "Final report complete at c48e308") {
		t.Fatalf("expected turn_quiescent + final output in notification body, got: %s", body)
	}

	// 5. Explicit ACK updates AckedEventSeq cleanly.
	ackedSub, err := st.AckSubscription(ctx, sub.ID, gotSub.LastEventSeq)
	if err != nil {
		t.Fatalf("AckSubscription: %v", err)
	}
	if ackedSub.AckedEventSeq != gotSub.LastEventSeq {
		t.Fatalf("expected AckedEventSeq=%d, got %d", gotSub.LastEventSeq, ackedSub.AckedEventSeq)
	}
}

// TestStoppedHistoricalSessionAutoSubscriptionDoesNotReplayPreBaselineEvent replays the exact
// production trace of 90e81124-656a-4df7-a65c-a7019ff5a108 / sub-6e7fa6687689:
//   - An already-stopped external Antigravity session has completed Turn #1 (pre-existing seq<=baselineEventSeq).
//   - Arming a new continuous "auto" subscription MUST report initialSnapshot=true and MUST NOT
//     immediately deliver the stale historical turn as a new completion notification.
//   - When a genuine new Turn #2 later executes and completes, it IS delivered normally.
func TestStoppedHistoricalSessionAutoSubscriptionDoesNotReplayPreBaselineEvent(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("LAP_GEMINI_HOME", tmp)
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "antigravity"))
	t.Setenv("ANTIGRAVITY_CLI_HOME", filepath.Join(tmp, "antigravity-cli"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()
	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	convID := "90e81124-656a-4df7-a65c-a7019ff5a108"
	targetURI := "lap://antigravity/" + convID
	subURI := "lap://codex/01a248c9-eeb9-7150-93b8-37c636446164"

	transcriptPath := filepath.Join(tmp, "antigravity", "brain", convID, ".system_generated", "logs", "transcript.jsonl")
	if err := os.MkdirAll(filepath.Dir(transcriptPath), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	turn1 := `{"type":"USER_INPUT","step_index":2805,"content":"Old task"}` + "\n" +
		`{"type":"PLANNER_RESPONSE","step_index":2806,"status":"DONE","content":"Old task completed yesterday."}` + "\n"
	if err := os.WriteFile(transcriptPath, []byte(turn1), 0o644); err != nil {
		t.Fatalf("write transcript: %v", err)
	}

	now := time.Now().UnixMilli()
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       targetURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "stopped",
		CapabilitiesJSON: `{"surface":"app","transcriptPath":"` + transcriptPath + `"}`,
		UpdatedAt:        now - 3600_000,
	})
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI: subURI,
		Driver:     "opencode",
		Ownership:  "observed",
		Status:     "idle",
		UpdatedAt:  now,
	})

	// Seed pre-existing historical lifecycle_events (turn_quiescent + session_stopped).
	snap0, err := ProbeSessionTurnState(ctx, st, mgr, targetURI)
	if err != nil {
		t.Fatalf("ProbeSessionTurnState: %v", err)
	}
	baselineEvSeq, _ := st.LatestLifecycleEventSeq(ctx, targetURI)
	if baselineEvSeq <= 0 {
		t.Fatalf("expected historical lifecycle events seeded, got %d", baselineEvSeq)
	}

	// Verify ComputeSubscriptionBaseline detects initialSnapshot=true and upgrades continuous auto -> next.
	effScope, baseTurn, baseEv, initialSnap, initialNote := ComputeSubscriptionBaseline(snap0, baselineEvSeq, "auto", true)
	if !initialSnap || effScope != "next" || baseTurn != snap0.TurnSeq || baseEv != baselineEvSeq || !strings.Contains(initialNote, "already stopped") {
		t.Fatalf("unexpected ComputeSubscriptionBaseline: scope=%q baseTurn=%d baseEv=%d initialSnap=%v note=%q",
			effScope, baseTurn, baseEv, initialSnap, initialNote)
	}

	// Even if a legacy row stored turn_scope="auto" directly, RunSubscriptionWorker MUST NOT deliver stale turn #1!
	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:                 "sub-6e7fa6687689",
		DedupKey:           SubscriptionDedupKey(targetURI, subURI, "auto", "quiescent", "", false),
		TargetURI:          targetURI,
		SubscriberURI:      subURI,
		TurnScope:          "auto", // intentionally legacy "auto" to test watcher guard too
		WaitUntil:          "quiescent",
		BaselineTurnSeq:    baseTurn,
		BaselineEventSeq:   baseEv,
		Once:               false,
		IncludeProgress:    false,
		ProgressIntervalMs: -1,
		StallTimeoutMs:     -1,
		ExpiresAtMs:        now + 60_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription: %v", err)
	}

	watchCtx, cancelWatch := context.WithCancel(ctx)
	watchDone := make(chan error, 1)
	go func() {
		watchDone <- RunSubscriptionWorker(watchCtx, st, mgr, sub.ID)
	}()

	// Wait 400ms: ZERO stale notification should be delivered for historical Turn #1!
	time.Sleep(400 * time.Millisecond)
	msgsBefore, _ := st.ListMessages(ctx, subURI, true, "", 20)
	if len(msgsBefore) != 0 {
		cancelWatch()
		<-watchDone
		t.Fatalf("BUG: stale historical event was falsely pushed before any new turn: %+v", msgsBefore)
	}

	// Now append a genuine NEW Turn #2 and confirm it IS delivered!
	turn2 := turn1 +
		`{"type":"USER_INPUT","step_index":2807,"content":"New task"}` + "\n" +
		`{"type":"PLANNER_RESPONSE","step_index":2808,"status":"DONE","content":"New task turn #2 finished."}` + "\n"
	if err := os.WriteFile(transcriptPath, []byte(turn2), 0o644); err != nil {
		t.Fatalf("write turn2: %v", err)
	}

	deadline := time.Now().Add(4 * time.Second)
	var deliveredMsgs []store.Message
	for time.Now().Before(deadline) {
		deliveredMsgs, _ = st.ListMessages(ctx, subURI, true, "", 20)
		if len(deliveredMsgs) > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancelWatch()
	<-watchDone

	if len(deliveredMsgs) != 1 || !strings.Contains(deliveredMsgs[0].Body, "New task turn #2 finished.") {
		t.Fatalf("expected exactly 1 notification for genuine new Turn #2, got %+v", deliveredMsgs)
	}
	if strings.Contains(deliveredMsgs[0].Body, "Initial Snapshot") {
		t.Fatalf("genuine new Turn #2 must NOT be labeled Initial Snapshot: %s", deliveredMsgs[0].Body)
	}
}
