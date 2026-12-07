package engine

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// TestPeerHostSubscriptionLivePushOverUDS verifies that watch subscription notifications
// targeting a managed PeerHost `.sock` use the supported `message.push` RPC method
// (instead of failing with -32601 `message.deliver`) and persist idempotently.
func TestPeerHostSubscriptionLivePushOverUDS(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()

	spawned, err := mgr.StartHostedSession(ctx, runtime.SpawnRequest{
		Driver: "mock",
		Role:   "lead-observer",
		Cwd:    tmp,
	})
	if err != nil {
		t.Fatalf("StartHostedSession: %v", err)
	}

	sub := &store.WatchSubscription{
		ID:            "sub-uds-live-1",
		TargetURI:     "lap://codex/worker-99",
		SubscriberURI: spawned.SessionURI,
		Status:        "active",
	}
	res := &WatchResult{
		Session:           store.SessionSummary{SessionURI: "lap://codex/worker-99", Status: "idle"},
		ObservedTurnID:    "T-1",
		TurnSeq:           1,
		TurnStatus:        "completed",
		EventKind:         "turn_quiescent",
		EndReason:         "codex_task_complete",
		EvidenceFreshness: "fresh",
		LatestOutput:      "All checks green",
	}

	rep, err := DeliverWatchNotificationForSub(ctx, st, mgr, res, spawned.SessionURI, sub, 7)
	if err != nil {
		t.Fatalf("DeliverWatchNotificationForSub: %v", err)
	}
	if rep.DeliveryChannel != "pushed_live" || rep.DeliveryState != "transport_delivered" || !rep.WakeupTriggered {
		t.Fatalf("expected live UDS push (pushed_live/transport_delivered/wakeupTriggered=true), got %+v", rep)
	}

	msgs, err := st.ListMessages(ctx, spawned.SessionURI, true, rep.MessageID, 10)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("expected exactly 1 persisted message for %s, got %+v err=%v", rep.MessageID, msgs, err)
	}
	if msgs[0].DeliveredAt == nil || msgs[0].AckedAt != nil {
		t.Fatalf("expected delivered_unacked (delivered_at!=nil, acked_at==nil), got %+v", msgs[0])
	}

	// Second call with same subscription & eventSeq must deduplicate cleanly.
	rep2, err := DeliverWatchNotificationForSub(ctx, st, mgr, res, spawned.SessionURI, sub, 7)
	if err != nil {
		t.Fatalf("second DeliverWatchNotificationForSub: %v", err)
	}
	if rep2.MessageID != rep.MessageID {
		t.Fatalf("expected idempotent messageId %q, got %q", rep.MessageID, rep2.MessageID)
	}
	msgsAfter, _ := st.ListMessages(ctx, spawned.SessionURI, true, "", 10)
	if len(msgsAfter) != 1 {
		t.Fatalf("expected no duplicate rows, got %d", len(msgsAfter))
	}
}

// TestManagedCodexMidTurnIdentityCoalesceAndProgress verifies that a managed Codex PeerHost
// binds its native thread_id + rolloutPath mid-turn as soon as `codex exec --json` emits
// `thread_id`, enabling progressObservable=true and observationMode=native_push while running.
func TestManagedCodexMidTurnIdentityCoalesceAndProgress(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()

	codexHome := filepath.Join(tmp, "codex-home")
	t.Setenv("CODEX_HOME", codexHome)
	rolloutDir := filepath.Join(codexHome, "sessions", "2026", "12", "07")
	if err := os.MkdirAll(rolloutDir, 0o755); err != nil {
		t.Fatal(err)
	}
	threadID := "thr-managed-live-1"
	rolloutPath := filepath.Join(rolloutDir, "rollout-2026-12-07-"+threadID+".jsonl")
	gateFile := filepath.Join(tmp, "codex-finish.gate")

	fakeCodex := filepath.Join(tmp, "fake-codex")
	rolloutTmp := rolloutPath + ".tmp"
	script := `#!/bin/sh
echo '{"type":"thread.started","thread_id":"` + threadID + `"}'
cat <<'EOF' > "` + rolloutTmp + `"
{"timestamp":"2026-12-07T09:00:00Z","type":"session_meta","payload":{"id":"` + threadID + `","cwd":"` + tmp + `"}}
{"timestamp":"2026-12-07T09:00:01Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-1"}}
{"timestamp":"2026-12-07T09:00:02Z","type":"response_item","payload":{"type":"function_call","name":"exec_command","call_id":"c1","arguments":"{\"cmd\":\"go test ./...\"}"}}
EOF
mv "` + rolloutTmp + `" "` + rolloutPath + `"
while [ ! -f "` + gateFile + `" ]; do
  sleep 0.05
done
echo '{"timestamp":"2026-12-07T09:00:05Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-1","last_agent_message":"codex ok"}}' >> "` + rolloutPath + `"
echo '{"type":"item.completed","item":{"type":"agent_message","text":"codex ok"}}'
`
	if err := os.WriteFile(fakeCodex, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	mgr.RegisterBackend("codex", runtime.CodexBackend{Binary: fakeCodex})

	spawned, err := mgr.StartHostedSession(ctx, runtime.SpawnRequest{
		Driver: "codex",
		Role:   "codex-worker",
		Cwd:    tmp,
	})
	if err != nil {
		t.Fatalf("StartHostedSession codex: %v", err)
	}

	turnDone := make(chan error, 1)
	go func() {
		_, tErr := mgr.SendTurn(ctx, runtime.TurnRequest{
			SessionURI: spawned.SessionURI,
			Prompt:     "Run audit checks",
		})
		turnDone <- tErr
	}()

	var boundSnap *TurnProbeSnapshot
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		snap, pErr := ProbeSessionTurnState(ctx, st, mgr, spawned.SessionURI)
		if pErr == nil && snap != nil && snap.ProgressObservable &&
			snap.NativeSessionURI == "lap://codex/"+threadID &&
			snap.Evidence.RawOffset > 0 && snap.Evidence.StepCount > 0 {
			boundSnap = snap
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = os.WriteFile(gateFile, []byte("done"), 0o644)
	if tErr := <-turnDone; tErr != nil {
		t.Fatalf("managed codex turn failed: %v", tErr)
	}

	if boundSnap == nil {
		t.Fatalf("expected mid-turn Codex native binding with ProgressObservable=true")
	}
	if boundSnap.ObservationMode != "native_push" || boundSnap.Evidence.SourceKind != "peer_uds+codex_rollout" {
		t.Fatalf("unexpected observation metadata: mode=%q sourceKind=%q", boundSnap.ObservationMode, boundSnap.Evidence.SourceKind)
	}
	if boundSnap.Evidence.RawOffset <= 0 || boundSnap.Evidence.StepCount < 1 {
		t.Fatalf("expected non-zero RawOffset and StepCount, got offset=%d steps=%d", boundSnap.Evidence.RawOffset, boundSnap.Evidence.StepCount)
	}
	sess, err := st.GetSession(ctx, spawned.SessionURI)
	if err != nil {
		t.Fatal(err)
	}
	sum := store.SummarizeSession(*sess)
	if sum.NativeSessionURI != "lap://codex/"+threadID {
		t.Fatalf("expected SessionSummary.NativeSessionURI=%q, got %q", "lap://codex/"+threadID, sum.NativeSessionURI)
	}
}

// TestManagedClaudeIdentityCoalesceAndProgress verifies that a managed Claude Code PeerHost
// binds its native session_id and transcript JSONL for progress observability and Turn 2 resume.
func TestManagedClaudeIdentityCoalesceAndProgress(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()

	claudeHome := filepath.Join(tmp, "claude-home")
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	nativeID := "claude-managed-77"
	projDir := filepath.Join(claudeHome, "projects", "test-proj")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}
	transcriptPath := filepath.Join(projDir, nativeID+".jsonl")
	if err := os.WriteFile(transcriptPath, []byte(
		`{"type":"user","uuid":"u1","sessionId":"`+nativeID+`","message":{"role":"user","content":"Check tests"}}`+"\n"+
			`{"type":"assistant","uuid":"a1","sessionId":"`+nativeID+`","message":{"role":"assistant","stop_reason":"end_turn","content":[{"type":"text","text":"All tests pass"}]}}`+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}

	fakeClaude := filepath.Join(tmp, "fake-claude")
	script := `#!/bin/sh
echo '{"session_id":"` + nativeID + `","result":"All tests pass","is_error":false}'
`
	if err := os.WriteFile(fakeClaude, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	mgr.RegisterBackend("claude-code", runtime.ClaudeBackend{Binary: fakeClaude})

	spawned, err := mgr.StartHostedSession(ctx, runtime.SpawnRequest{
		Driver: "claude-code",
		Role:   "claude-worker",
		Cwd:    tmp,
	})
	if err != nil {
		t.Fatalf("StartHostedSession claude-code: %v", err)
	}
	if _, err := mgr.SendTurn(ctx, runtime.TurnRequest{
		SessionURI: spawned.SessionURI,
		Prompt:     "Check tests",
	}); err != nil {
		t.Fatalf("SendTurn claude-code: %v", err)
	}

	snap, err := ProbeSessionTurnState(ctx, st, mgr, spawned.SessionURI)
	if err != nil {
		t.Fatalf("ProbeSessionTurnState: %v", err)
	}
	if snap.NativeSessionURI != "lap://claude-code/"+nativeID {
		t.Fatalf("expected NativeSessionURI=%q, got %q", "lap://claude-code/"+nativeID, snap.NativeSessionURI)
	}
	if !snap.ProgressObservable || snap.ObservationMode != "native_push" || snap.Evidence.SourceKind != "peer_uds+claude_jsonl" {
		t.Fatalf("expected bound Claude transcript observability, got progressObservable=%v mode=%q sourceKind=%q",
			snap.ProgressObservable, snap.ObservationMode, snap.Evidence.SourceKind)
	}
}

// TestOpenCodeProbeDoesNotParseBinarySQLiteAsJSONL verifies that probing an observed OpenCode
// session backed by opencode.db never feeds the binary SQLite file into parseGenericJSONL,
// and honestly reports sourceKind="opencode_sqlite" with progressObservable=false.
func TestOpenCodeProbeDoesNotParseBinarySQLiteAsJSONL(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()

	ocDir := filepath.Join(tmp, "opencode-data")
	if err := os.MkdirAll(ocDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAP_OPENCODE_DATA_DIR", ocDir)

	dbPath := filepath.Join(ocDir, "opencode.db")
	db, err := sql.Open("sqlite", "file:"+dbPath)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	_, err = db.Exec(`
CREATE TABLE session_v2 (
	id TEXT PRIMARY KEY,
	parent_id TEXT,
	directory TEXT,
	title TEXT,
	model TEXT,
	time_updated INTEGER,
	time_created INTEGER,
	time_archived INTEGER
);
CREATE TABLE session_message (
	id TEXT PRIMARY KEY,
	session_id TEXT,
	type TEXT,
	seq INTEGER,
	time_created INTEGER,
	data TEXT
);
INSERT INTO session_v2 VALUES ('ses_oc_1', '', '/work/oc', 'OpenCode Audit', 'claude-sonnet', ?, ?, 0);
INSERT INTO session_message VALUES ('m1', 'ses_oc_1', 'user', 1, ?, '{"text":"Audit opencode"}');
INSERT INTO session_message VALUES ('m2', 'ses_oc_1', 'assistant', 2, ?, '{"text":"Audit complete"}');
`, now, now, now-1000, now)
	if err != nil {
		_ = db.Close()
		t.Fatalf("seed opencode.db: %v", err)
	}
	_ = db.Close()

	if _, err := indexer.SyncAll(ctx, st, indexer.SyncOptions{}); err != nil {
		t.Fatalf("SyncAll: %v", err)
	}

	snap, err := ProbeSessionTurnState(ctx, st, mgr, "lap://opencode/ses_oc_1")
	if err != nil {
		t.Fatalf("ProbeSessionTurnState opencode: %v", err)
	}
	if snap.Freshness != "fresh" {
		t.Fatalf("expected fresh opencode snapshot, got %+v", snap)
	}
	if snap.ProgressObservable {
		t.Fatalf("expected ProgressObservable=false for SQLite-only observed opencode session (must not parse opencode.db as JSONL)")
	}
	if snap.Evidence.SourceKind != "opencode_sqlite" {
		t.Fatalf("expected sourceKind=opencode_sqlite, got %q (sourcePath=%q)", snap.Evidence.SourceKind, snap.Evidence.SourcePath)
	}
	if strings.HasSuffix(snap.Evidence.SourcePath, ".db") {
		t.Fatalf("must not treat binary opencode.db as JSONL SourcePath, got %q", snap.Evidence.SourcePath)
	}
	if len(snap.Turns) != 1 || !strings.Contains(snap.LastTurnOutput, "Audit complete") {
		t.Fatalf("expected parsed opencode turn output, got turns=%+v output=%q", snap.Turns, snap.LastTurnOutput)
	}
}

// TestGeminiCLIChatJSONTurnProbe verifies that pretty-printed Gemini CLI chat JSON files
// are persisted with transcriptPath and parsed accurately into TurnRecords (not 0 turns via JSONL).
func TestGeminiCLIChatJSONTurnProbe(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	isolateExternalHomes(t, tmp)
	ctx := context.Background()

	geminiHome := filepath.Join(tmp, "gemini-home")
	t.Setenv("LAP_GEMINI_HOME", geminiHome)
	chatsDir := filepath.Join(geminiHome, "tmp", "proj-abc", "chats")
	if err := os.MkdirAll(chatsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	chatPath := filepath.Join(chatsDir, "session-gem-1.json")
	prettyJSON := `{
  "sessionId": "gem-pretty-1",
  "cwd": "/work/gemini",
  "messages": [
    {
      "id": "u-1",
      "type": "user",
      "timestamp": "2026-12-07T09:00:00Z",
      "content": "Summarize release notes"
    },
    {
      "id": "g-1",
      "type": "gemini",
      "timestamp": "2026-12-07T09:00:04Z",
      "content": "Release v0.1.1 includes cross-driver fixes."
    }
  ]
}
`
	if err := os.WriteFile(chatPath, []byte(prettyJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := indexer.SyncAll(ctx, st, indexer.SyncOptions{}); err != nil {
		t.Fatalf("SyncAll: %v", err)
	}

	snap, err := ProbeSessionTurnState(ctx, st, mgr, "lap://gemini-cli/gem-pretty-1")
	if err != nil {
		t.Fatalf("ProbeSessionTurnState gemini-cli: %v", err)
	}
	if snap.Freshness != "fresh" || !snap.ProgressObservable {
		t.Fatalf("expected fresh observable gemini-cli probe, got freshness=%q progressObservable=%v", snap.Freshness, snap.ProgressObservable)
	}
	if snap.Evidence.SourceKind != "gemini_chat_json" || snap.Evidence.SourcePath != chatPath {
		t.Fatalf("expected gemini_chat_json at %q, got kind=%q path=%q", chatPath, snap.Evidence.SourceKind, snap.Evidence.SourcePath)
	}
	if len(snap.Turns) != 1 || snap.TurnState != "completed" || !strings.Contains(snap.LastTurnOutput, "Release v0.1.1") {
		t.Fatalf("expected 1 completed Gemini turn with output, got turns=%+v state=%q output=%q", snap.Turns, snap.TurnState, snap.LastTurnOutput)
	}
}
