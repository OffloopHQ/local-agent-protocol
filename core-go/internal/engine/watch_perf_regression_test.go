package engine

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestParseDriverRawFileCached_AvoidsReparseOnUnchangedFileAndDetectsMutations(t *testing.T) {
	tmp := t.TempDir()
	path := filepath.Join(tmp, "transcript.jsonl")

	line1 := `{"step_index":1,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"hello"}` + "\n"
	line2 := `{"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"world"}` + "\n"
	if err := os.WriteFile(path, []byte(line1+line2), 0o600); err != nil {
		t.Fatal(err)
	}

	readOnce := func() ([]TurnRecord, int64) {
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		fi, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		turns, off, err := parseDriverRawFileCached("antigravity", path, f, fi)
		if err != nil {
			t.Fatalf("parseDriverRawFileCached: %v", err)
		}
		return turns, off
	}

	// 1. Cold parse populates cache.
	turns1, off1 := readOnce()
	if len(turns1) != 1 || turns1[0].Output != "world" || off1 != int64(len(line1+line2)) {
		t.Fatalf("unexpected initial parse: turns=%+v off=%d", turns1, off1)
	}

	// Mutating the returned slice must NOT corrupt the cached entry.
	turns1[0].WorkPending = true
	turns1[0].Output = "mutated"

	// 2. Warm parse on unchanged file returns clean cached copy.
	turns2, off2 := readOnce()
	if len(turns2) != 1 || turns2[0].WorkPending || turns2[0].Output != "world" || off2 != off1 {
		t.Fatalf("cached parse returned corrupted or mismatched entry: turns=%+v off=%d", turns2, off2)
	}

	// 3. Appending a new turn invalidates cache and detects the new turn.
	line3 := `{"step_index":3,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"second"}` + "\n"
	line4 := `{"step_index":4,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"done2"}` + "\n"
	fAppend, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fAppend.WriteString(line3 + line4); err != nil {
		t.Fatal(err)
	}
	_ = fAppend.Close()

	turns3, off3 := readOnce()
	if len(turns3) != 2 || turns3[1].Output != "done2" || off3 <= off1 {
		t.Fatalf("expected cache invalidation on append: turns=%+v off=%d", turns3, off3)
	}

	// 4. Same-size, same-mtime in-place rewrite must still invalidate via head/tail fingerprint.
	fiBefore, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	rewritten := strings.Replace(line1+line2+line3+line4, `"done2"`, `"doneX"`, 1)
	if int64(len(rewritten)) != fiBefore.Size() {
		t.Fatalf("test setup error: rewritten length %d != %d", len(rewritten), fiBefore.Size())
	}
	if err := os.WriteFile(path, []byte(rewritten), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(path, fiBefore.ModTime(), fiBefore.ModTime())

	turns4, _ := readOnce()
	if len(turns4) != 2 || turns4[1].Output != "doneX" {
		t.Fatalf("expected fingerprint cache invalidation on same-size/same-mtime rewrite, got %+v", turns4)
	}
}

func TestProbeManagedSession_AlreadyCrashedDoesNotRewriteSessionRow(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	t.Setenv("LAP_HOME", tmp)
	t.Setenv("HOME", tmp)

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	deadSock := filepath.Join(tmp, "dead.sock")
	if err := os.WriteFile(deadSock, []byte("dead"), 0o600); err != nil {
		t.Fatal(err)
	}
	initialUpdatedAt := time.Now().Add(-10 * time.Minute).UnixMilli()
	uri := "lap://mock/sess-already-crashed"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: uri,
		Driver:     "mock",
		Ownership:  "managed",
		Status:     "crashed",
		PID:        999999,
		SocketPath: deadSock,
		UpdatedAt:  initialUpdatedAt,
	}); err != nil {
		t.Fatal(err)
	}

	snap, err := ProbeSessionTurnState(ctx, st, nil, uri)
	if err != nil {
		t.Fatalf("ProbeSessionTurnState: %v", err)
	}
	if snap.Freshness != "fresh" || snap.TurnState != "crashed" {
		t.Fatalf("expected fresh crashed snapshot, got freshness=%q turnState=%q", snap.Freshness, snap.TurnState)
	}

	after, err := st.GetSession(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	if after.UpdatedAt != initialUpdatedAt {
		t.Fatalf("already-crashed session row was rewritten: updated_at changed from %d to %d", initialUpdatedAt, after.UpdatedAt)
	}
}

func TestRunSubscriptionWorker_IdleBackoffStillDetectsNewTurnPromptly(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	t.Setenv("LAP_HOME", tmp)
	t.Setenv("HOME", tmp)
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "gemini"))

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	transcriptPath := filepath.Join(tmp, "transcript.jsonl")
	appendJSONLine(t, transcriptPath, `{"step_index":1,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"turn 1"}`)
	appendJSONLine(t, transcriptPath, `{"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"turn 1 done"}`)

	targetURI := "lap://antigravity/conv-idle-backoff"
	subURI := "lap://codex/coord-idle-backoff"
	capsBytes, _ := json.Marshal(map[string]any{
		"surface":        "app",
		"transcriptPath": transcriptPath,
	})
	now := time.Now().UnixMilli()
	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       targetURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "idle",
			CapabilitiesJSON: string(capsBytes),
			UpdatedAt:        now,
		},
		{
			SessionURI: subURI,
			Driver:     "codex",
			Ownership:  "observed",
			Status:     "idle",
			UpdatedAt:  now,
		},
	}); err != nil {
		t.Fatal(err)
	}

	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:               "sub-idle-backoff-1",
		DedupKey:         SubscriptionDedupKeyWithFilter(targetURI, subURI, "next", "quiescent", "", false, "final,blocker", 1),
		TargetURI:        targetURI,
		SubscriberURI:    subURI,
		TurnScope:        "next",
		WaitUntil:        "quiescent",
		BaselineTurnSeq:  1,
		Once:             false,
		Status:           "active",
		EventFilter:      "final,blocker",
		ExpiresAtMs:      now + 60_000,
	})
	if err != nil {
		t.Fatal(err)
	}

	workerCtx, cancelWorker := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- RunSubscriptionWorker(workerCtx, st, nil, sub.ID)
	}()

	// Let the watcher settle while idle, then append Turn 2.
	time.Sleep(250 * time.Millisecond)
	appendJSONLine(t, transcriptPath, `{"step_index":3,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"turn 2"}`)
	appendJSONLine(t, transcriptPath, `{"step_index":4,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"turn 2 done"}`)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		msgs, _ := st.InboxMessages(ctx, subURI, 10)
		if len(msgs) > 0 && strings.Contains(msgs[0].Body, "turn 2 done") {
			cancelWorker()
			<-done
			return
		}
		time.Sleep(50 * time.Millisecond)
	}

	cancelWorker()
	<-done
	msgs, _ := st.InboxMessages(ctx, subURI, 10)
	t.Fatalf("expected Turn 2 completion notification after idle backoff, got %d messages: %+v", len(msgs), msgs)
}

func TestPeerHostStatusWait_UnblocksOnStateChangeAndStop(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	rtDir, err := os.MkdirTemp("/tmp", "lap-sw-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(rtDir) })
	t.Setenv("LAP_HOME", tmp)
	t.Setenv("XDG_RUNTIME_DIR", rtDir)

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	spawnRes, err := mgr.StartHostedSession(ctx, runtime.SpawnRequest{
		Driver: "mock",
		Cwd:    tmp,
	})
	if err != nil {
		t.Fatalf("Spawn mock: %v", err)
	}

	rawInit, err := rpc.CallUnix(ctx, spawnRes.SocketPath, "status.get", nil)
	if err != nil {
		t.Fatalf("status.get: %v", err)
	}
	var initInfo runtime.PeerStatusInfo
	if err := json.Unmarshal(rawInit, &initInfo); err != nil {
		t.Fatalf("unmarshal status.get: %v", err)
	}
	if initInfo.StateVersion == 0 {
		t.Fatalf("expected non-zero initial StateVersion, got %+v", initInfo)
	}

	// Start blocking status.wait over UDS; trigger PeerHost.Stop() after 30ms and verify prompt wakeup.
	waitDone := make(chan struct{})
	var waitedInfo runtime.PeerStatusInfo
	var waitErr error
	go func() {
		defer close(waitDone)
		wCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		raw, err := rpc.CallUnix(wCtx, spawnRes.SocketPath, "status.wait", map[string]any{
			"afterVersion": initInfo.StateVersion,
			"timeoutMs":    5000,
		})
		if err != nil {
			waitErr = err
			return
		}
		waitErr = json.Unmarshal(raw, &waitedInfo)
	}()

	time.Sleep(30 * time.Millisecond)
	startStop := time.Now()
	if err := mgr.Stop(ctx, spawnRes.SessionURI); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	select {
	case <-waitDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("status.wait did not unblock promptly after PeerHost.Stop")
	}
	if elapsed := time.Since(startStop); elapsed > 500*time.Millisecond {
		t.Fatalf("status.wait took too long to unblock after Stop: %v", elapsed)
	}
	if waitErr == nil && waitedInfo.Status != "stopped" && waitedInfo.StateVersion <= initInfo.StateVersion {
		t.Fatalf("expected stopped or bumped StateVersion, got %+v", waitedInfo)
	}
}

func TestRunSubscriptionWorker_EventDrivenZeroLeaseWritesAndInstantCancel(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	t.Setenv("LAP_HOME", tmp)
	t.Setenv("HOME", tmp)
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "gemini"))

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	transcriptPath := filepath.Join(tmp, "transcript.jsonl")
	appendJSONLine(t, transcriptPath, `{"step_index":1,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"turn 1"}`)
	appendJSONLine(t, transcriptPath, `{"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"turn 1 done"}`)

	targetURI := "lap://antigravity/conv-ev-cancel"
	subURI := "lap://codex/coord-ev-cancel"
	capsBytes, _ := json.Marshal(map[string]any{
		"surface":        "app",
		"transcriptPath": transcriptPath,
	})
	now := time.Now().UnixMilli()
	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       targetURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "idle",
			CapabilitiesJSON: string(capsBytes),
			UpdatedAt:        now,
		},
		{
			SessionURI: subURI,
			Driver:     "codex",
			Ownership:  "observed",
			Status:     "idle",
			UpdatedAt:  now,
		},
	}); err != nil {
		t.Fatal(err)
	}

	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:              "sub-ev-cancel-1",
		DedupKey:        SubscriptionDedupKeyWithFilter(targetURI, subURI, "next", "quiescent", "", false, "final,blocker", 1),
		TargetURI:       targetURI,
		SubscriberURI:   subURI,
		TurnScope:       "next",
		WaitUntil:       "quiescent",
		BaselineTurnSeq: 1,
		Once:            false,
		Status:          "active",
		EventFilter:     "final,blocker",
		ExpiresAtMs:     now + 3_600_000,
	})
	if err != nil {
		t.Fatal(err)
	}

	workerCtx, cancelWorker := context.WithCancel(ctx)
	defer cancelWorker()
	done := make(chan error, 1)
	go func() {
		done <- RunSubscriptionWorker(workerCtx, st, nil, sub.ID)
	}()

	// Wait for lease acquisition, then verify updated_at does not churn while idle.
	var acquiredUpdatedAt int64
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cur, gErr := st.GetSubscription(ctx, sub.ID)
		if gErr == nil && cur != nil && cur.WatcherPID == os.Getpid() {
			acquiredUpdatedAt = cur.UpdatedAt
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if acquiredUpdatedAt == 0 {
		t.Fatalf("worker did not acquire subscription lease")
	}
	time.Sleep(200 * time.Millisecond)
	curAfterIdle, err := st.GetSubscription(ctx, sub.ID)
	if err != nil {
		t.Fatal(err)
	}
	if curAfterIdle.UpdatedAt != acquiredUpdatedAt {
		t.Fatalf("expected zero SQLite lease heartbeat writes while idle, updated_at changed %d -> %d", acquiredUpdatedAt, curAfterIdle.UpdatedAt)
	}

	// CancelSubscription writes state.db-wal and must wake + exit RunSubscriptionWorker promptly via fsnotify.
	cancelStart := time.Now()
	if _, err := st.CancelSubscription(ctx, sub.ID); err != nil {
		t.Fatalf("CancelSubscription: %v", err)
	}
	select {
	case wErr := <-done:
		if wErr != nil {
			t.Fatalf("RunSubscriptionWorker returned error on cancel: %v", wErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("RunSubscriptionWorker did not exit promptly after CancelSubscription")
	}
	if elapsed := time.Since(cancelStart); elapsed > 1*time.Second {
		t.Fatalf("event-driven cancel took too long: %v", elapsed)
	}
}
