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

type blockingAntigravityBackend struct {
	releaseCh <-chan struct{}
	binding   *runtime.NativeSessionBinding
	output    string
}

func (b *blockingAntigravityBackend) Name() string { return "antigravity" }

func (b *blockingAntigravityBackend) RunTurn(ctx context.Context, _ *store.Session, _ string, _ map[string]any, _ <-chan string) (*runtime.TurnResult, error) {
	if b.binding != nil {
		runtime.NotifyNativeSessionBinding(ctx, *b.binding)
	}
	select {
	case <-b.releaseCh:
	case <-ctx.Done():
		return &runtime.TurnResult{Status: "interrupted"}, ctx.Err()
	}
	out := b.output
	if out == "" {
		out = "done"
	}
	return &runtime.TurnResult{Status: "completed", Output: out}, nil
}

// a. Unbound managed CLI process: ProgressObservable=false, ObservationMode=polled_degraded,
// SourceKind=peer_uds_process_only, Freshness=fresh; watcher emits ZERO false stall_detected
// alerts past StallTimeoutMs and DOES emit real turn_quiescent when the turn finishes.
func TestManagedCoalesce_UnboundCLIProcessNoFalseStall(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	targetURI := "lap://antigravity/managed-unbound-1"
	subURI := "lap://claude-code/observer-unbound"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: subURI,
		Driver:     "claude-code",
		Ownership:  "observed",
		Status:     "idle",
		UpdatedAt:  now,
	}); err != nil {
		t.Fatalf("UpsertSession subscriber: %v", err)
	}

	releaseCh := make(chan struct{})
	backend := &blockingAntigravityBackend{
		releaseCh: releaseCh,
		output:    "unbound turn finished",
	}
	host, err := runtime.NewPeerHost(ctx, st, &store.Session{
		SessionURI: targetURI,
		Driver:     "antigravity",
		Ownership:  "managed",
		Status:     "idle",
		UpdatedAt:  now,
	}, backend, false)
	if err != nil {
		t.Fatalf("NewPeerHost: %v", err)
	}
	t.Cleanup(func() {
		select {
		case <-releaseCh:
		default:
			close(releaseCh)
		}
		_ = host.Stop(context.Background())
	})

	turnDone := make(chan error, 1)
	go func() {
		_, err := host.SendTurn(ctx, runtime.TurnRequest{
			SessionURI: targetURI,
			Prompt:     "Run opaque CLI task",
		})
		turnDone <- err
	}()

	var snap *TurnProbeSnapshot
	waitForCondition(t, 3*time.Second, func() bool {
		s, pErr := ProbeSessionTurnState(ctx, st, mgr, targetURI)
		if pErr == nil && s != nil && s.TurnState == "running" {
			snap = s
			return true
		}
		return false
	}, "managed unbound session to enter running state")

	if snap.ProgressObservable {
		t.Fatalf("expected ProgressObservable=false for unbound CLI process, got true")
	}
	if snap.ObservationMode != "polled_degraded" {
		t.Fatalf("expected ObservationMode=polled_degraded, got %q", snap.ObservationMode)
	}
	if snap.Evidence.SourceKind != "peer_uds_process_only" {
		t.Fatalf("expected SourceKind=peer_uds_process_only, got %q", snap.Evidence.SourceKind)
	}
	if snap.Freshness != "fresh" {
		t.Fatalf("expected Freshness=fresh for PeerHost lifecycle, got %q", snap.Freshness)
	}
	if snap.Evidence.ProgressObservable == nil || *snap.Evidence.ProgressObservable {
		t.Fatalf("expected Evidence.ProgressObservable=false pointer, got %v", snap.Evidence.ProgressObservable)
	}
	body := formatWatchNotificationBody(buildWatchResultFromProbe(ctx, st, mgr, snap, nil, false, false), nil)
	if !strings.Contains(body, "progressObservable=false") {
		t.Fatalf("expected Evidence line to include progressObservable=false, got:\n%s", body)
	}

	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:             "sub-managed-unbound-1",
		TargetURI:      targetURI,
		SubscriberURI:  subURI,
		TurnScope:      "auto",
		WaitUntil:      "quiescent",
		StallTimeoutMs: 80,
		Once:           true,
		Status:         "active",
		ExpiresAtMs:    now + 30_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription: %v", err)
	}

	workerCtx, cancelWorker := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- RunSubscriptionWorker(workerCtx, st, mgr, sub.ID)
	}()
	t.Cleanup(func() {
		cancelWorker()
		<-workerDone
	})

	// Sleep 5x StallTimeoutMs: ZERO false stall_detected alerts may fire!
	time.Sleep(420 * time.Millisecond)
	if got := countMessagesWithSubstring(ctx, st, subURI, "event=stall_detected"); got != 0 {
		t.Fatalf("expected 0 false stall_detected messages on unbound managed CLI process, got %d", got)
	}

	// Release the turn: watcher MUST deliver real turn_quiescent completion!
	close(releaseCh)
	if err := <-turnDone; err != nil {
		t.Fatalf("SendTurn failed: %v", err)
	}

	waitForCondition(t, 3*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, subURI, "unbound turn finished") == 1
	}, "real completion notification after unbound managed turn finishes")

	if got := countMessagesWithSubstring(ctx, st, subURI, "event=stall_detected"); got != 0 {
		t.Fatalf("expected 0 stall_detected messages across entire unbound turn lifecycle, got %d", got)
	}
}

// b. Mid-turn AntigravityBackend binding: fake `agy` creates transcript.jsonl mid-turn,
// appends events over time, then exits with JSON output. PeerHost binds NativeSessionURI &
// TranscriptPath mid-turn, probeManagedSession reports ProgressObservable=true, RawOffset>0,
// SourceKind="peer_uds+antigravity_transcript", watcher fires 0 false stalls while growing,
// and coalesces real completion on exit.
func TestManagedCoalesce_AntigravityMidTurnBindingAndProgress(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	agyHome := filepath.Join(tmp, "agy")
	convID := "conv-midturn-bind-1"
	transcriptDir := filepath.Join(agyHome, "antigravity-cli", "brain", convID, ".system_generated", "logs")
	transcriptPath := filepath.Join(transcriptDir, "transcript.jsonl")

	scriptPath := filepath.Join(t.TempDir(), "fake-agy.sh")
	script := fmt.Sprintf(`#!/bin/sh
mkdir -p %q
printf '%%s\n' '{"type":"USER_INPUT","step_index":1,"status":"DONE","content":"Implement managed coalescing"}' >> %q
printf '%%s\n' '{"type":"PLANNER_RESPONSE","step_index":2,"status":"RUNNING","tool_calls":[{"name":"update_focus","args":{"focus":"Step 1: Scanning files"}}]}' >> %q
sleep 0.2
printf '%%s\n' '{"type":"PLANNER_RESPONSE","step_index":3,"status":"RUNNING","tool_calls":[{"name":"run_command","args":{"CommandLine":"go test"}}]}' >> %q
sleep 0.2
printf '%%s\n' '{"type":"PLANNER_RESPONSE","step_index":4,"status":"RUNNING","tool_calls":[{"name":"update_focus","args":{"focus":"Step 2: Verifying output"}}]}' >> %q
sleep 0.2
printf '%%s\n' '{"type":"PLANNER_RESPONSE","step_index":5,"status":"DONE","content":"coalesced ok"}' >> %q
printf '%%s\n' '{"conversation_id":"%s","result":"coalesced ok"}'
`, transcriptDir, transcriptPath, transcriptPath, transcriptPath, transcriptPath, transcriptPath, convID)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake agy script: %v", err)
	}

	targetURI := "lap://antigravity/managed-bound-1"
	subURI := "lap://claude-code/observer-bound"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: subURI,
		Driver:     "claude-code",
		Ownership:  "observed",
		Status:     "idle",
		UpdatedAt:  now,
	}); err != nil {
		t.Fatalf("UpsertSession subscriber: %v", err)
	}

	host, err := runtime.NewPeerHost(ctx, st, &store.Session{
		SessionURI: targetURI,
		Driver:     "antigravity",
		Ownership:  "managed",
		Status:     "idle",
		UpdatedAt:  now,
	}, runtime.AntigravityBackend{Binary: scriptPath}, false)
	if err != nil {
		t.Fatalf("NewPeerHost: %v", err)
	}
	t.Cleanup(func() { _ = host.Stop(context.Background()) })

	turnDone := make(chan error, 1)
	go func() {
		_, err := host.SendTurn(ctx, runtime.TurnRequest{
			SessionURI: targetURI,
			Prompt:     "Implement managed coalescing",
		})
		turnDone <- err
	}()

	var boundSnap *TurnProbeSnapshot
	waitForCondition(t, 4*time.Second, func() bool {
		s, pErr := ProbeSessionTurnState(ctx, st, mgr, targetURI)
		if pErr == nil && s != nil && s.ProgressObservable && s.Evidence.RawOffset > 0 && s.NativeSessionURI != "" {
			boundSnap = s
			return true
		}
		return false
	}, "mid-turn AntigravityBackend native binding and observable raw offset")

	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:                 "sub-managed-bound-1",
		TargetURI:          targetURI,
		SubscriberURI:      subURI,
		TurnScope:          "auto",
		WaitUntil:          "quiescent",
		ProgressIntervalMs: 100,
		StallTimeoutMs:     600,
		Once:               true,
		Status:             "active",
		ExpiresAtMs:        now + 30_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription: %v", err)
	}

	workerCtx, cancelWorker := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- RunSubscriptionWorker(workerCtx, st, mgr, sub.ID)
	}()
	t.Cleanup(func() {
		cancelWorker()
		<-workerDone
	})

	if boundSnap.NativeSessionURI != "lap://antigravity/"+convID {
		t.Fatalf("expected NativeSessionURI=lap://antigravity/%s, got %q", convID, boundSnap.NativeSessionURI)
	}
	if boundSnap.Evidence.SourceKind != "peer_uds+antigravity_transcript" {
		t.Fatalf("expected SourceKind=peer_uds+antigravity_transcript, got %q", boundSnap.Evidence.SourceKind)
	}
	if boundSnap.ObservationMode != "native_push" {
		t.Fatalf("expected ObservationMode=native_push once bound, got %q", boundSnap.ObservationMode)
	}
	if boundSnap.Evidence.RawOffset <= 0 {
		t.Fatalf("expected RawOffset > 0, got %d", boundSnap.Evidence.RawOffset)
	}

	if err := <-turnDone; err != nil {
		t.Fatalf("SendTurn failed: %v", err)
	}

	waitForCondition(t, 4*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, subURI, "coalesced ok") == 1
	}, "coalesced turn completion notification")

	if got := countMessagesWithSubstring(ctx, st, subURI, "event=stall_detected"); got != 0 {
		t.Fatalf("expected 0 false stall_detected messages while transcript grew, got %d", got)
	}
}

// c. Genuine stall on bound managed session: managed session bound to a real transcript
// that stops growing (RawOffset > 0, ProgressObservable = true) DOES fire stall_detected
// with real rawOffset > 0.
func TestManagedCoalesce_GenuineStallOnBoundManagedSession(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	convID := "conv-bound-stall-1"
	transcriptPath := filepath.Join(tmp, "bound-stall-transcript.jsonl")
	appendLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":1,"status":"DONE","content":"Run hanging command"}`)
	appendLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":2,"status":"RUNNING","tool_calls":[{"name":"run_command","args":{"CommandLine":"./hang.sh"}}]}`)

	targetURI := "lap://antigravity/managed-bound-stall-1"
	subURI := "lap://claude-code/observer-bound-stall"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: subURI,
		Driver:     "claude-code",
		Ownership:  "observed",
		Status:     "idle",
		UpdatedAt:  now,
	}); err != nil {
		t.Fatalf("UpsertSession subscriber: %v", err)
	}

	releaseCh := make(chan struct{})
	backend := &blockingAntigravityBackend{
		releaseCh: releaseCh,
		binding: &runtime.NativeSessionBinding{
			NativeID:       convID,
			NativeURI:      "lap://antigravity/" + convID,
			Surface:        "cli",
			TranscriptPath: transcriptPath,
		},
		output: "eventually done",
	}
	host, err := runtime.NewPeerHost(ctx, st, &store.Session{
		SessionURI: targetURI,
		Driver:     "antigravity",
		Ownership:  "managed",
		Status:     "idle",
		UpdatedAt:  now,
	}, backend, false)
	if err != nil {
		t.Fatalf("NewPeerHost: %v", err)
	}
	t.Cleanup(func() {
		select {
		case <-releaseCh:
		default:
			close(releaseCh)
		}
		_ = host.Stop(context.Background())
	})

	go func() {
		_, _ = host.SendTurn(ctx, runtime.TurnRequest{
			SessionURI: targetURI,
			Prompt:     "Run hanging command",
		})
	}()

	var snap *TurnProbeSnapshot
	waitForCondition(t, 3*time.Second, func() bool {
		s, pErr := ProbeSessionTurnState(ctx, st, mgr, targetURI)
		if pErr == nil && s != nil && s.TurnState == "running" && s.ProgressObservable && s.Evidence.RawOffset > 0 {
			snap = s
			return true
		}
		return false
	}, "bound managed session to report running with ProgressObservable=true")

	if snap.Evidence.SourceKind != "peer_uds+antigravity_transcript" {
		t.Fatalf("expected peer_uds+antigravity_transcript, got %q", snap.Evidence.SourceKind)
	}

	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:             "sub-managed-bound-stall-1",
		TargetURI:      targetURI,
		SubscriberURI:  subURI,
		TurnScope:      "auto",
		WaitUntil:      "quiescent",
		StallTimeoutMs: 100,
		Once:           true,
		Status:         "active",
		ExpiresAtMs:    now + 30_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription: %v", err)
	}

	workerCtx, cancelWorker := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- RunSubscriptionWorker(workerCtx, st, mgr, sub.ID)
	}()
	t.Cleanup(func() {
		cancelWorker()
		<-workerDone
	})

	waitForCondition(t, 3*time.Second, func() bool {
		return countMessagesWithSubstring(ctx, st, subURI, "event=stall_detected") >= 1
	}, "genuine stall_detected alert on bound managed session")

	msgs, err := st.ListMessages(ctx, subURI, true, "", 50)
	if err != nil {
		t.Fatalf("ListMessages: %v", err)
	}
	foundPositiveOffset := false
	for _, m := range msgs {
		if strings.Contains(m.Body, "event=stall_detected") {
			if strings.Contains(m.Body, "rawOffset=0") {
				t.Fatalf("expected genuine stall alert to report rawOffset > 0, got:\n%s", m.Body)
			}
			if strings.Contains(m.Body, fmt.Sprintf("rawOffset=%d", snap.Evidence.RawOffset)) {
				foundPositiveOffset = true
			}
		}
	}
	if !foundPositiveOffset {
		t.Fatalf("expected stall_detected alert with rawOffset=%d, got msgs: %+v", snap.Evidence.RawOffset, msgs)
	}
}

// d. source_missing NEVER equals stopped: external session with missing raw file returns
// Freshness="source_missing", TurnState="unknown", ProgressObservable=false (NOT stopped),
// and watcher does NOT emit session_stopped.
func TestManagedCoalesce_SourceMissingNeverEqualsStopped(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	targetURI := "lap://antigravity/missing-source-1"
	subURI := "lap://claude-code/observer-missing"
	missingPath := filepath.Join(tmp, "does-not-exist", "transcript.jsonl")

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       targetURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "stopped",
			CapabilitiesJSON: `{"surface":"app","transcriptPath":` + mustJSONString(missingPath) + `}`,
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

	snap, err := ProbeSessionTurnState(ctx, st, mgr, targetURI)
	if err != nil {
		t.Fatalf("ProbeSessionTurnState: %v", err)
	}
	if snap.Freshness != "source_missing" {
		t.Fatalf("expected Freshness=source_missing, got %q", snap.Freshness)
	}
	if snap.TurnState != "unknown" {
		t.Fatalf("expected TurnState=unknown (NEVER stopped) on source_missing, got %q", snap.TurnState)
	}
	if snap.ProgressObservable {
		t.Fatalf("expected ProgressObservable=false on source_missing")
	}

	res, err := WaitForCompletion(ctx, st, mgr, WatchOptions{
		SessionURI:   targetURI,
		TurnScope:    "auto",
		WaitUntil:    "quiescent",
		Timeout:      120 * time.Millisecond,
		PollInterval: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("WaitForCompletion: %v", err)
	}
	if !res.TimedOut || res.EvidenceFreshness != "source_missing" || res.TurnStatus != "unknown" || res.EventKind == "session_stopped" {
		t.Fatalf("expected timedOut=true, source_missing, turnStatus=unknown, eventKind!=session_stopped, got %+v", res)
	}

	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:            "sub-source-missing-1",
		TargetURI:     targetURI,
		SubscriberURI: subURI,
		TurnScope:     "auto",
		WaitUntil:     "quiescent",
		Once:          true,
		Status:        "active",
		ExpiresAtMs:   now + 30_000,
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription: %v", err)
	}

	workerCtx, cancelWorker := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- RunSubscriptionWorker(workerCtx, st, mgr, sub.ID)
	}()
	time.Sleep(250 * time.Millisecond)
	cancelWorker()
	<-workerDone

	if got := countMessagesWithSubstring(ctx, st, subURI, "session_stopped"); got != 0 {
		t.Fatalf("expected 0 session_stopped notifications on source_missing, got %d", got)
	}
}

// e. Stale app transcriptPath self-heals to antigravity-cli: external antigravity session in
// state.db has status="stopped" and non-existent app transcriptPath, while live running
// transcript.jsonl exists under antigravity-cli -> probeExternalSession heals transcriptPath
// to cli, parses live events, and reports TurnState="running" & Freshness="fresh".
func TestManagedCoalesce_StaleAppTranscriptPathSelfHealsToCLI(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	agyHome := filepath.Join(tmp, "agy")
	convID := "conv-self-heal-cli-1"
	targetURI := "lap://antigravity/" + convID

	staleAppPath := filepath.Join(agyHome, "antigravity", "brain", convID, ".system_generated", "logs", "transcript.jsonl")
	cliTranscriptDir := filepath.Join(agyHome, "antigravity-cli", "brain", convID, ".system_generated", "logs")
	cliTranscriptPath := filepath.Join(cliTranscriptDir, "transcript.jsonl")
	if err := os.MkdirAll(cliTranscriptDir, 0o755); err != nil {
		t.Fatalf("MkdirAll cli transcript dir: %v", err)
	}
	appendLine(t, cliTranscriptPath, `{"type":"USER_INPUT","step_index":1,"status":"DONE","content":"Run live CLI task"}`)
	appendLine(t, cliTranscriptPath, `{"type":"PLANNER_RESPONSE","step_index":2,"status":"RUNNING","tool_calls":[{"name":"run_command","args":{"CommandLine":"go test ./..."}}]}`)

	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       targetURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "stopped",
		CapabilitiesJSON: `{"surface":"app","transcriptPath":` + mustJSONString(staleAppPath) + `,"statusSource":"antigravity_db_idle"}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatalf("UpsertSession: %v", err)
	}

	snap, err := ProbeSessionTurnState(ctx, st, mgr, targetURI)
	if err != nil {
		t.Fatalf("ProbeSessionTurnState: %v", err)
	}
	if snap.Freshness != "fresh" {
		t.Fatalf("expected Freshness=fresh after self-heal, got %q (err=%s)", snap.Freshness, snap.RefreshError)
	}
	if snap.TurnState != "running" {
		t.Fatalf("expected TurnState=running from live CLI transcript (must NOT be overridden by stale stopped), got %q", snap.TurnState)
	}
	if !snap.ProgressObservable {
		t.Fatalf("expected ProgressObservable=true after self-heal")
	}
	if snap.Evidence.RawOffset <= 0 {
		t.Fatalf("expected RawOffset > 0 after self-heal, got %d", snap.Evidence.RawOffset)
	}
	if snap.Evidence.SourcePath != cliTranscriptPath {
		t.Fatalf("expected healed SourcePath=%q, got %q", cliTranscriptPath, snap.Evidence.SourcePath)
	}

	healedSess, err := st.GetSession(ctx, targetURI)
	if err != nil {
		t.Fatalf("GetSession after self-heal: %v", err)
	}
	if healedSess.Status != "running" {
		t.Fatalf("expected state.db session status healed to running, got %q", healedSess.Status)
	}
	var caps map[string]any
	if err := json.Unmarshal([]byte(healedSess.CapabilitiesJSON), &caps); err != nil {
		t.Fatalf("unmarshal healed CapabilitiesJSON: %v", err)
	}
	if gotPath, _ := caps["transcriptPath"].(string); gotPath != cliTranscriptPath {
		t.Fatalf("expected healed transcriptPath=%q, got %q", cliTranscriptPath, gotPath)
	}
	if gotSurf, _ := caps["surface"].(string); gotSurf != "cli" {
		t.Fatalf("expected healed surface=cli, got %q", gotSurf)
	}
}
