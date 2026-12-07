package engine

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestCrashedManagedSession_ResumesViaNativeCLIAndClearsStaleSocket(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	t.Setenv("LAP_HOME", tmpDir)
	t.Setenv("HOME", tmpDir)

	st, err := store.Open(ctx, filepath.Join(tmpDir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	argsLog := filepath.Join(tmpDir, "agy-args.log")
	mockAgy := filepath.Join(tmpDir, "mock-agy.sh")
	script := `#!/bin/sh
echo "$*" >> "` + argsLog + `"
echo '{"conversation_id":"7b7f7397-rec","result":"recovered via native cli"}'
exit 0
`
	if err := os.WriteFile(mockAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAP_AGY_BIN", mockAgy)

	staleSock := filepath.Join(tmpDir, "dead-peer.sock")
	if err := os.WriteFile(staleSock, []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}

	managedURI := "lap://antigravity/sess-crashed1"
	nativeURI := "lap://antigravity/7b7f7397-rec"
	capsBytes, _ := json.Marshal(map[string]any{
		"nativeConversationId": "7b7f7397-rec",
		"nativeSessionUri":     nativeURI,
		"surface":              "cli",
	})
	now := time.Now().UnixMilli()
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       managedURI,
		Driver:           "antigravity",
		Ownership:        "managed",
		Status:           "crashed",
		PID:              999999,
		SocketPath:       staleSock,
		Cwd:              tmpDir,
		CapabilitiesJSON: string(capsBytes),
		UpdatedAt:        now - 5000,
	}); err != nil {
		t.Fatal(err)
	}

	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	// Calling ValidateSendTurn & SendTurn via the NATIVE URI alias MUST succeed by falling back
	// to native CLI `--resume 7b7f7397-rec`, clearing the stale socket and healing status.
	if err := mgr.ValidateSendTurn(ctx, nativeURI); err != nil {
		t.Fatalf("ValidateSendTurn(native alias to crashed managed CLI): %v", err)
	}
	res, err := mgr.SendTurn(ctx, runtime.TurnRequest{
		SessionURI: nativeURI,
		Prompt:     "continue verification",
	})
	if err != nil {
		t.Fatalf("SendTurn(native alias to crashed managed CLI): %v", err)
	}
	if res == nil || !strings.Contains(res.Output, "recovered via native cli") {
		t.Fatalf("expected recovered native CLI output, got %+v", res)
	}

	argsBytes, _ := os.ReadFile(argsLog)
	if !strings.Contains(string(argsBytes), "--resume 7b7f7397-rec") {
		t.Fatalf("expected mock agy invoked with --resume 7b7f7397-rec, got:\n%s", string(argsBytes))
	}

	healed, err := st.GetSession(ctx, managedURI)
	if err != nil {
		t.Fatal(err)
	}
	if healed.SocketPath != "" || healed.Status != "idle" {
		t.Fatalf("expected stale SocketPath cleared and status='idle' after native CLI recovery, got sock=%q status=%q", healed.SocketPath, healed.Status)
	}
}

func TestCrashedManagedSession_WithoutResumableNativeCLI_RejectsUpfrontWithRecoveryHint(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	t.Setenv("LAP_HOME", tmpDir)
	t.Setenv("HOME", tmpDir)

	st, err := store.Open(ctx, filepath.Join(tmpDir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	staleSock := filepath.Join(tmpDir, "dead-mock.sock")
	_ = os.WriteFile(staleSock, []byte("stale"), 0o600)

	managedURI := "lap://mock/sess-crashed-mock"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: managedURI,
		Driver:     "mock",
		Ownership:  "managed",
		Status:     "crashed",
		PID:        999999,
		SocketPath: staleSock,
		Cwd:        tmpDir,
		UpdatedAt:  time.Now().UnixMilli() - 5000,
	}); err != nil {
		t.Fatal(err)
	}

	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	err = mgr.ValidateSendTurn(ctx, managedURI)
	if err == nil || !strings.Contains(err.Error(), "recoveryHint") {
		t.Fatalf("expected upfront ValidateSendTurn rejection with recoveryHint for unresumable crashed PeerHost, got: %v", err)
	}
}

func TestNextScopeSubscription_NeverReplaysPreBaselineHistoricalCrash_AndExternalResumeHealsSummary(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	t.Setenv("LAP_HOME", tmpDir)
	t.Setenv("HOME", tmpDir)

	st, err := store.Open(ctx, filepath.Join(tmpDir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	transcriptPath := filepath.Join(tmpDir, "transcript.jsonl")
	appendJSONLine(t, transcriptPath, `{"step_index":1,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"Initial work"}`)
	appendJSONLine(t, transcriptPath, `{"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"Done initial"}`)
	oldTime := time.Now().Add(-10 * time.Second)
	_ = os.Chtimes(transcriptPath, oldTime, oldTime)

	managedURI := "lap://antigravity/sess-crash-hist"
	nativeURI := "lap://antigravity/7b7f7397-hist"
	coordURI := "lap://codex/coord-crash-hist"
	capsBytes, _ := json.Marshal(map[string]any{
		"nativeConversationId": "7b7f7397-hist",
		"nativeSessionUri":     nativeURI,
		"surface":              "cli",
		"transcriptPath":       transcriptPath,
	})
	crashTime := time.Now().Add(-2 * time.Second).UnixMilli()
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       managedURI,
		Driver:           "antigravity",
		Ownership:        "managed",
		Status:           "crashed",
		PID:              999999,
		SocketPath:       "",
		Cwd:              tmpDir,
		CapabilitiesJSON: string(capsBytes),
		UpdatedAt:        crashTime,
	}); err != nil {
		t.Fatal(err)
	}

	_, crashSeq, err := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID:    "ev-hist-crash-12",
		SessionURI: managedURI,
		TurnID:     "turn-hist-12",
		TurnSeq:    12,
		Method:     "event.status",
		Kind:       "session_crashed",
		Status:     "crashed",
		EndReason:  "process_crashed",
		CreatedAt:  crashTime,
	})
	if err != nil {
		t.Fatal(err)
	}

	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:               "sub-next-no-crash-replay",
		DedupKey:         SubscriptionDedupKeyWithFilter(managedURI, coordURI, "next", "quiescent", "", true, "final,blocker", 12),
		TargetURI:        managedURI,
		SubscriberURI:    coordURI,
		TurnScope:        "next",
		WaitUntil:        "quiescent",
		BaselineTurnSeq:  12,
		BaselineEventSeq: crashSeq,
		Once:             true,
		Status:           "active",
		EventFilter:      "final,blocker",
		ExpiresAtMs:      time.Now().UnixMilli() + 60_000,
	})
	if err != nil {
		t.Fatal(err)
	}

	workerCtx, cancelWorker := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- RunSubscriptionWorker(workerCtx, st, nil, sub.ID)
	}()

	time.Sleep(300 * time.Millisecond)
	cancelWorker()
	<-workerDone

	if msgs, _ := st.InboxMessages(ctx, coordURI, 10); len(msgs) != 0 {
		t.Fatalf("expected 0 notifications (must never replay pre-baseline crash seq %d), got %+v", crashSeq, msgs)
	}

	// Now simulate external `agy --conversation 7b7f7397-hist` appending a newer step (mtime > crashTime).
	appendJSONLine(t, transcriptPath, `{"step_index":3,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"Resumed externally via agy --conversation"}`)
	newTime := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(transcriptPath, newTime, newTime)

	sessRow, err := st.GetSession(ctx, managedURI)
	if err != nil {
		t.Fatal(err)
	}
	if !indexer.ReconcileManagedAntigravityBinding(ctx, st, sessRow) {
		t.Fatalf("expected ReconcileManagedAntigravityBinding to heal crashed status after external transcript activity")
	}
	if sessRow.Status != "running" || sessRow.SocketPath != "" {
		t.Fatalf("expected healed status='running' and empty SocketPath, got status=%q sock=%q", sessRow.Status, sessRow.SocketPath)
	}
}
