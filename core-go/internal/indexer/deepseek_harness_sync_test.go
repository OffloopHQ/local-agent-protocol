package indexer

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func compressZstdFrame(t *testing.T, payload string) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	if _, err := enc.Write([]byte(payload)); err != nil {
		t.Fatalf("zstd write: %v", err)
	}
	if err := enc.Close(); err != nil {
		t.Fatalf("zstd close: %v", err)
	}
	return buf.Bytes()
}

func TestDeepSeekHarnessZstdIncrementalAndLegacySync(t *testing.T) {
	_, _, _, _, st := setupIsolatedEnv(t)
	dshHome := filepath.Join(t.TempDir(), "dsh")
	t.Setenv("LAP_DSH_HOME", dshHome)
	ctx := context.Background()

	// Seed secret files to verify non-intrusion (must never be indexed).
	if err := os.MkdirAll(dshHome, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dshHome, ".credentials.yaml"), []byte("secret_token: SHOULD_NOT_APPEAR\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dshHome, ".env"), []byte("DEEPSEEK_API_KEY=SHOULD_NOT_APPEAR\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Workspace metadata + v7 projcache.
	if err := os.MkdirAll(filepath.Join(dshHome, "storages", "session_projcache", "sessions"), 0o755); err != nil {
		t.Fatal(err)
	}
	wsJSON := `{
  "unit": {"name": "workspace", "version": 2},
  "global": {"archivedSessionIds": ["legacy-v0-sess"]},
  "tables": {
    "workspaces": {
      "ws-1": {"path": "/tmp/dsh-proj", "title": "dsh-proj", "sessionIds": ["v4-sess-1"]}
    }
  }
}`
	if err := os.WriteFile(filepath.Join(dshHome, "storages", "workspace.json"), []byte(wsJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	projCacheJSON := `{
  "version": 7,
  "record": {
    "identity": {"formatVersion": 4, "createdAt": 1798114012580, "cwd": "/tmp/dsh-proj"},
    "rows": {
      "title": {"ver": 1, "seq": 10, "val": "Refactor auth middleware"},
      "turnBoundary": {"ver": 2, "seq": 10, "val": {"openTurnStartSeq": null, "lastTurn": 1}},
      "approvalState": {"ver": 1, "seq": 10, "val": {"policy": "ask", "turnOpen": false}}
    }
  }
}`
	if err := os.WriteFile(filepath.Join(dshHome, "storages", "session_projcache", "sessions", "v4-sess-1.json"), []byte(projCacheJSON), 0o644); err != nil {
		t.Fatal(err)
	}

	// Create v4 .jsonl.zstd session.
	v4Dir := filepath.Join(dshHome, "sessions", "--tmp-dsh-proj--", "v4-sess-1")
	if err := os.MkdirAll(v4Dir, 0o755); err != nil {
		t.Fatal(err)
	}
	v4Log := filepath.Join(v4Dir, "session.v4.jsonl.zstd")
	frame1 := strings.Join([]string{
		`{"type":"session","version":4,"id":"v4-sess-1","createdAt":1798114012580,"cwd":"/tmp/dsh-proj","delegationDepth":0}`,
		`{"type":"request/header","seq":1,"time":1798114012600,"data":{"header":{"config":{"model":"deepseek-v4-flash"}}}}`,
		`{"type":"turn/start","seq":2,"time":1798114013000,"data":{"turn":1}}`,
		`{"type":"user/message","seq":3,"time":1798114013010,"data":{"content":[{"type":"text","text":"Audit the token middleware"}]}}`,
		`{"type":"assistant/message","seq":4,"time":1798114014000,"data":{"turn":1,"step":1,"message":{"role":"assistant","content":[{"type":"reasoning","text":"Checking middleware files"},{"type":"text","text":"Let me inspect auth.go"}]}}}`,
		`{"type":"tool/call","seq":5,"time":1798114014100,"data":{"turn":1,"step":1,"callId":"call_1","name":"read_file","arguments":"{\"file_path\":\"internal/auth.go\"}"}}`,
		`{"type":"tool/result","seq":6,"time":1798114014200,"data":{"turn":1,"step":1,"message":{"role":"tool","toolCallId":"call_1","content":[{"type":"text","text":"package auth"}]}}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(v4Log, compressZstdFrame(t, frame1), 0o644); err != nil {
		t.Fatal(err)
	}

	// Create legacy v0 session.jsonl.zstd (with chunk noise that should be ignored).
	v0Dir := filepath.Join(dshHome, "sessions", "--tmp-legacy--", "legacy-v0-sess")
	if err := os.MkdirAll(v0Dir, 0o755); err != nil {
		t.Fatal(err)
	}
	v0Log := filepath.Join(v0Dir, "session.jsonl.zstd")
	v0Content := strings.Join([]string{
		`{"type":"session","version":0,"id":"legacy-v0-sess","createdAt":1787629197420,"cwd":"/tmp/legacy"}`,
		`{"type":"session/title","seq":1,"time":1787629197500,"data":{"title":"Legacy upgrade check"}}`,
		`{"type":"assistant/chunk","seq":2,"time":1787629197600,"data":{"turn":1,"step":1,"chunk":{"type":"block-start"}}}`,
		`{"type":"reasoning-chunks","seq0":3,"time0":1787629197610,"data":{"texts":["noise"]}}`,
		`{"type":"user/message","seq":4,"time":1787629197620,"data":{"content":[{"type":"text","text":"Run legacy check"}]}}`,
		`{"type":"tool/result","seq":5,"time":1787629197700,"data":{"turn":1,"step":1,"message":{"content":[{"type":"tool-result","toolCallId":"c1","content":[{"type":"text","text":"nested legacy result"}]}]}}}`,
		`{"type":"turn/end","seq":6,"time":1787629197800,"data":{"turn":1,"reason":{"kind":"completed"}}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(v0Log, compressZstdFrame(t, v0Content), 0o644); err != nil {
		t.Fatal(err)
	}

	rep1, err := SyncAll(ctx, st, SyncOptions{})
	if err != nil {
		t.Fatalf("first SyncAll: %v", err)
	}
	// v4: user(1) + reasoning(1) + assistant text(1) + tool_call(1) + tool_result(1) = 5
	// v0: user(1) + tool_result(1) = 2
	if rep1.EventsIndexed != 7 {
		t.Fatalf("expected 7 events indexed across v4 + v0, got %d (warnings=%v)", rep1.EventsIndexed, rep1.Warnings)
	}

	// Re-sync without changes -> 0 new events.
	repNoop, err := SyncAll(ctx, st, SyncOptions{})
	if err != nil {
		t.Fatalf("noop SyncAll: %v", err)
	}
	if repNoop.EventsIndexed != 0 {
		t.Fatalf("expected 0 events on noop sync, got %d", repNoop.EventsIndexed)
	}

	// Verify v4 session metadata and summary.
	sess, err := st.GetSession(ctx, "lap://deepseek-harness/v4-sess-1")
	if err != nil {
		t.Fatalf("GetSession v4: %v", err)
	}
	if sess.Cwd != "/tmp/dsh-proj" || sess.Driver != "deepseek-harness" {
		t.Fatalf("unexpected v4 session: %+v", sess)
	}
	sum := store.SummarizeSession(*sess)
	if sum.Surface != "desktop" || sum.Title != "Refactor auth middleware" || !sum.CanSendTurn {
		t.Fatalf("unexpected v4 summary: %+v", sum)
	}

	// Append a second concatenated zstd frame (simulating live append) -> only delta indexed, zero duplicates!
	frame2 := strings.Join([]string{
		`{"type":"assistant/message","seq":7,"time":1798114015000,"data":{"turn":1,"step":2,"message":{"role":"assistant","content":[{"type":"text","text":"All auth checks passed."}]}}}`,
		`{"type":"turn/end","seq":8,"time":1798114015100,"data":{"turn":1,"reason":{"kind":"completed"}}}`,
	}, "\n") + "\n"
	f, err := os.OpenFile(v4Log, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(compressZstdFrame(t, frame2)); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()
	// Bump mtime cleanly to guarantee cursor invalidation across coarse filesystem clocks.
	future := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(v4Log, future, future)

	rep2, err := SyncAll(ctx, st, SyncOptions{})
	if err != nil {
		t.Fatalf("second SyncAll: %v", err)
	}
	if rep2.EventsIndexed != 1 {
		t.Fatalf("expected exactly 1 delta event indexed after multi-frame append, got %d", rep2.EventsIndexed)
	}

	evs, err := st.ListTranscriptEvents(ctx, "lap://deepseek-harness/v4-sess-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 6 {
		t.Fatalf("expected 6 total v4 events, got %d", len(evs))
	}
	if evs[3].ToolName != "read_file" || !strings.Contains(evs[3].FilesTouched, "internal/auth.go") {
		t.Fatalf("unexpected tool call event: %+v", evs[3])
	}
	if evs[5].TextSnippet != "All auth checks passed." {
		t.Fatalf("unexpected appended assistant text: %+v", evs[5])
	}

	// Verify slice inspection works cleanly on .zstd without leaking binary bytes.
	sliceRes, err := st.InspectTranscript(ctx, "lap://deepseek-harness/v4-sess-1", "slice", 6, 6, 4096)
	if err != nil {
		t.Fatalf("InspectTranscript slice: %v", err)
	}
	evList, _ := sliceRes["events"].([]map[string]any)
	if len(evList) != 1 || evList[0]["content"] != "All auth checks passed." {
		t.Fatalf("unexpected slice output for zstd event: %+v", sliceRes)
	}

	// Verify LoadTranscriptEventsFromDisk works on .zstd.
	diskEvs, err := LoadTranscriptEventsFromDisk(ctx, st, sess)
	if err != nil || len(diskEvs) != 6 {
		t.Fatalf("LoadTranscriptEventsFromDisk: len=%d err=%v", len(diskEvs), err)
	}

	// Verify FastDiscoverRecentSessions finds both sessions.
	fastList, total, byDrv, err := FastDiscoverRecentSessions(ctx, store.SessionFilter{
		IncludeAll: true,
		Driver:     "deepseek-harness",
		Limit:      20,
	})
	if err != nil || total != 2 || len(fastList) != 2 || byDrv["deepseek-harness"] != 2 {
		t.Fatalf("FastDiscoverRecentSessions unexpected: total=%d len=%d byDrv=%v err=%v", total, len(fastList), byDrv, err)
	}

	// Verify FTS search finds transcript text and NEVER leaks secrets.
	hits, err := st.SearchTranscripts(ctx, "middleware", 10)
	if err != nil || len(hits) == 0 {
		t.Fatalf("expected FTS hit for middleware, got %v err=%v", hits, err)
	}
	secretHits, err := st.SearchTranscripts(ctx, "SHOULD_NOT_APPEAR", 10)
	if err != nil || len(secretHits) != 0 {
		t.Fatalf("secret leaked into FTS index: %v", secretHits)
	}
}

func TestDeepSeekHarnessLockLiveLifecycleTruth(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("POSIX flock lock test")
	}
	_, _, _, _, st := setupIsolatedEnv(t)
	dshHome := filepath.Join(t.TempDir(), "dsh-lock")
	t.Setenv("LAP_DSH_HOME", dshHome)
	ctx := context.Background()

	sessDir := filepath.Join(dshHome, "sessions", "--tmp-live--", "live-dsh-1")
	if err := os.MkdirAll(sessDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Plain uncompressed session.v4.jsonl with an open turn.
	logPath := filepath.Join(sessDir, "session.v4.jsonl")
	initial := strings.Join([]string{
		`{"type":"session","version":4,"id":"live-dsh-1","createdAt":1798114012580,"cwd":"/tmp/live"}`,
		`{"type":"turn/start","seq":1,"time":1798114013000,"data":{"turn":1}}`,
		`{"type":"user/message","seq":2,"time":1798114013010,"data":{"content":[{"type":"text","text":"Working..."}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(logPath, []byte(initial), 0o644); err != nil {
		t.Fatal(err)
	}

	// Acquire exclusive flock on session.lock to simulate live DeepSeek Harness writer.
	release, err := acquireExclusiveFlock(filepath.Join(sessDir, "session.lock"))
	if err != nil {
		t.Fatalf("acquireExclusiveFlock: %v", err)
	}
	defer func() {
		if release != nil {
			release()
		}
	}()

	if _, err := SyncAll(ctx, st, SyncOptions{}); err != nil {
		t.Fatalf("SyncAll while locked: %v", err)
	}
	s1, err := st.GetSession(ctx, "lap://deepseek-harness/live-dsh-1")
	if err != nil {
		t.Fatal(err)
	}
	if s1.Status != "running" || s1.Ownership != "attached" {
		t.Fatalf("expected running/attached while lock held with open turn, got status=%q ownership=%q", s1.Status, s1.Ownership)
	}

	// Close the turn while keeping the lock held -> should transition to idle/attached on RefreshSession.
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"type":"turn/end","seq":3,"time":1798114014000,"data":{"turn":1,"reason":{"kind":"completed"}}}` + "\n")
	_ = f.Close()

	s2, err := RefreshSession(ctx, st, "lap://deepseek-harness/live-dsh-1")
	if err != nil {
		t.Fatal(err)
	}
	if s2.Status != "idle" || s2.Ownership != "attached" {
		t.Fatalf("expected idle/attached after turn/end with lock held, got status=%q ownership=%q", s2.Status, s2.Ownership)
	}

	// Release lock -> should transition to stopped/observed.
	release()
	release = nil
	s3, err := RefreshSession(ctx, st, "lap://deepseek-harness/live-dsh-1")
	if err != nil {
		t.Fatal(err)
	}
	if s3.Status != "stopped" || s3.Ownership != "observed" {
		t.Fatalf("expected stopped/observed after lock release, got status=%q ownership=%q", s3.Status, s3.Ownership)
	}
}
