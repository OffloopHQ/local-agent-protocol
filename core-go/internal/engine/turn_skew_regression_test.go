package engine

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestReconcilePeerTurns_StaleIdleStatusDoesNotCompleteNewerRunningTurn(t *testing.T) {
	turns := []TurnRecord{
		{
			TurnSeq: 1,
			TurnID:  "turn-1",
			Status:  "completed",
			Output:  "turn 1 out",
		},
		{
			TurnSeq: 2,
			TurnID:  "turn-2",
			Status:  "running",
			Output:  "",
		},
	}
	staleIdle := runtime.PeerStatusInfo{
		Status:         "idle",
		ActiveTurnID:   "",
		LastTurnID:     "turn-1",
		LastTurnStatus: "completed",
		TurnSeq:        1,
		LastOutput:     "turn 1 out",
	}

	got := reconcilePeerTurns(turns, staleIdle)
	if len(got) != 2 {
		t.Fatalf("expected 2 turns, got %d: %+v", len(got), got)
	}
	if got[1].TurnID != "turn-2" || got[1].Status != "running" {
		t.Fatalf("expected turn-2 to remain running despite stale turn-1 idle status.get, got %+v", got[1])
	}
	if got[1].Output != "" {
		t.Fatalf("expected turn-2 output to stay empty (no turn-1 output bleed), got %q", got[1].Output)
	}
}

func TestProbeManagedSession_StaleStatusGetSkewPreservesRunningTurn2AndScopesOutput(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	st, err := store.Open(ctx, filepath.Join(tmpDir, "state.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	var mu sync.Mutex
	statusInfo := runtime.PeerStatusInfo{
		Status:         "idle",
		ActiveTurnID:   "",
		LastTurnID:     "turn-1",
		LastTurnStatus: "completed",
		TurnSeq:        1,
		LastOutput:     "turn 1 out",
	}
	sockDir, err := os.MkdirTemp("", "lap-skew-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "p.sock")
	ln, err := rpc.ListenUnix(sockPath, func(_ context.Context, req rpc.Request) (any, *rpc.Error) {
		if req.Method == "status.get" {
			mu.Lock()
			copyInfo := statusInfo
			mu.Unlock()
			return copyInfo, nil
		}
		return nil, &rpc.Error{Code: -32601, Message: "method not found"}
	})
	if err != nil {
		t.Fatalf("rpc.ListenUnix: %v", err)
	}
	defer ln.Close()

	now := time.Now().UnixMilli()
	sessURI := "lap://mock/sess-skew-regression"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: sessURI,
		Driver:     "mock",
		Ownership:  "managed",
		Status:     "running",
		SocketPath: sockPath,
		Cwd:        tmpDir,
		UpdatedAt:  now,
	}); err != nil {
		t.Fatal(err)
	}

	// Seed Turn #1 completed + assistant transcript event, and Turn #2 started (running).
	if _, _, err := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID:    "ev-turn1-start",
		SessionURI: sessURI,
		TurnID:     "turn-1",
		TurnSeq:    1,
		Method:     "event.turn",
		Kind:       "turn_started",
		Status:     "running",
		CreatedAt:  now - 1000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.InsertTranscriptEvent(ctx, &store.TranscriptEvent{
		SessionURI:  sessURI,
		TurnID:      "turn-1",
		Seq:         1,
		Role:        "assistant",
		Kind:        "message",
		TextSnippet: "turn 1 out",
		CreatedAt:   now - 900,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID:       "ev-turn1-end",
		SessionURI:    sessURI,
		TurnID:        "turn-1",
		TurnSeq:       1,
		Method:        "event.turn",
		Kind:          "turn_completed",
		Status:        "completed",
		EndReason:     "completed",
		OutputSnippet: "turn 1 out",
		CreatedAt:     now - 800,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID:    "ev-turn2-start",
		SessionURI: sessURI,
		TurnID:     "turn-2",
		TurnSeq:    2,
		Method:     "event.turn",
		Kind:       "turn_started",
		Status:     "running",
		CreatedAt:  now - 10,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Direct probe under status.get skew MUST observe Turn #2 as running with NO Turn #1 output bleed.
	snap, err := ProbeSessionTurnState(ctx, st, nil, sessURI)
	if err != nil {
		t.Fatalf("ProbeSessionTurnState: %v", err)
	}
	if snap.TurnState != "running" || snap.ActiveTurnID != "turn-2" || snap.TurnSeq != 2 {
		t.Fatalf("expected running turn-2 (seq=2), got state=%q active=%q seq=%d", snap.TurnState, snap.ActiveTurnID, snap.TurnSeq)
	}
	if snap.LastTurnOutput != "" {
		t.Fatalf("expected empty LastTurnOutput while turn-2 is running, got %q", snap.LastTurnOutput)
	}
	if len(snap.Turns) != 2 || snap.Turns[1].Status != "running" || snap.Turns[1].Output != "" {
		t.Fatalf("expected snap.Turns[1] running with empty output, got %+v", snap.Turns)
	}

	// 2. WaitForCompletion with BaselineTurnSeq=1 MUST NOT fire prematurely while status.get is still at TurnSeq=1.
	waitDone := make(chan *WatchResult, 1)
	waitErr := make(chan error, 1)
	go func() {
		res, wErr := WaitForCompletion(ctx, st, nil, WatchOptions{
			SessionURI:       sessURI,
			WaitUntil:        "quiescent",
			TurnScope:        "next",
			BaselineCaptured: true,
			BaselineTurnSeq:  1,
			Timeout:          3 * time.Second,
			PollInterval:     25 * time.Millisecond,
		})
		if wErr != nil {
			waitErr <- wErr
			return
		}
		waitDone <- res
	}()

	// Let WaitForSession poll multiple times under the stale status.get skew; it must stay waiting.
	select {
	case res := <-waitDone:
		t.Fatalf("WaitForSession fired prematurely under stale status.get skew: %+v", res)
	case wErr := <-waitErr:
		t.Fatalf("WaitForSession errored prematurely: %v", wErr)
	case <-time.After(120 * time.Millisecond):
	}

	// 3. Now commit Turn #2 completion in SQLite + status.get; WaitForSession must emit Turn #2's real output.
	if err := st.InsertTranscriptEvent(ctx, &store.TranscriptEvent{
		SessionURI:  sessURI,
		TurnID:      "turn-2",
		Seq:         2,
		Role:        "assistant",
		Kind:        "message",
		TextSnippet: "turn 2 out",
		CreatedAt:   time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID:       "ev-turn2-end",
		SessionURI:    sessURI,
		TurnID:        "turn-2",
		TurnSeq:       2,
		Method:        "event.turn",
		Kind:          "turn_completed",
		Status:        "completed",
		EndReason:     "completed",
		OutputSnippet: "turn 2 out",
		CreatedAt:     time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	statusInfo = runtime.PeerStatusInfo{
		Status:         "idle",
		ActiveTurnID:   "",
		LastTurnID:     "turn-2",
		LastTurnStatus: "completed",
		TurnSeq:        2,
		LastOutput:     "turn 2 out",
	}
	mu.Unlock()

	select {
	case wErr := <-waitErr:
		t.Fatalf("WaitForSession failed: %v", wErr)
	case res := <-waitDone:
		if res.TimedOut || res.ObservedTurnID != "turn-2" || res.TurnSeq != 2 || res.LatestOutput != "turn 2 out" {
			t.Fatalf("expected converged turn-2 with 'turn 2 out', got %+v", res)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for WaitForSession after turn-2 completion")
	}
}
