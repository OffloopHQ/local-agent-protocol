package indexer

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func mustParseCaps(t *testing.T, raw string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatalf("unmarshal caps %q: %v", raw, err)
	}
	return m
}

func seedCodexStateDB(t *testing.T, codexHome string, rows [][]any) string {
	t.Helper()
	if err := os.MkdirAll(codexHome, 0o755); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(codexHome, "state_5.sqlite")
	db, err := sql.Open("sqlite", "file:"+dbPath)
	if err != nil {
		t.Fatalf("open codex state db: %v", err)
	}
	_, err = db.Exec(`
CREATE TABLE threads (
	id TEXT PRIMARY KEY,
	rollout_path TEXT,
	cwd TEXT,
	title TEXT,
	archived INTEGER,
	git_branch TEXT,
	git_origin_url TEXT,
	agent_path TEXT,
	updated_at_ms INTEGER,
	preview TEXT
);`)
	if err != nil {
		_ = db.Close()
		t.Fatalf("create threads table: %v", err)
	}
	for _, r := range rows {
		_, err := db.Exec(
			`INSERT INTO threads (id, rollout_path, cwd, title, archived, git_branch, git_origin_url, agent_path, updated_at_ms, preview) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			r...,
		)
		if err != nil {
			_ = db.Close()
			t.Fatalf("insert thread row: %v", err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return dbPath
}

func TestCodexLifecycleTruthFlockAndRolloutTail(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("OS-kernel flock writer locks are Unix-only")
	}
	codexHome, _, _, _, st := setupIsolatedEnv(t)
	ctx := context.Background()

	sessDir := filepath.Join(codexHome, "sessions", "2026", "12", "06")
	if err := os.MkdirAll(sessDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Case 1: rollout ending in function_call (with trailing token_count accounting line).
	rolloutRunning := filepath.Join(sessDir, "rollout-running.jsonl")
	if err := os.WriteFile(rolloutRunning, []byte(
		`{"timestamp":"2026-12-06T08:00:00Z","type":"session_meta","payload":{"id":"thr-running","cwd":"/work/repo"}}`+"\n"+
			`{"timestamp":"2026-12-06T08:00:01Z","type":"response_item","payload":{"type":"function_call","name":"exec_command","call_id":"c1","arguments":"{}"}}`+"\n"+
			`{"timestamp":"2026-12-06T08:00:02Z","type":"event_msg","payload":{"type":"token_count","total":123}}`+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}

	// Case 2: rollout ending in task_complete (with trailing token_usage_record).
	rolloutIdle := filepath.Join(sessDir, "rollout-idle.jsonl")
	if err := os.WriteFile(rolloutIdle, []byte(
		`{"timestamp":"2026-12-06T08:00:00Z","type":"session_meta","payload":{"id":"thr-idle","cwd":"/work/repo"}}`+"\n"+
			`{"timestamp":"2026-12-06T08:00:03Z","type":"event_msg","payload":{"type":"task_complete"}}`+"\n"+
			`{"timestamp":"2026-12-06T08:00:04Z","type":"token_usage_record","payload":{"tokens":50}}`+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}

	// Case 3: missing rollout file.
	missingRollout := filepath.Join(sessDir, "does-not-exist.jsonl")

	nowMs := time.Now().UnixMilli()
	seedCodexStateDB(t, codexHome, [][]any{
		{"thr-running", rolloutRunning, "/work/repo", "Running Thread", 0, "main", "", "", nowMs, "Working"},
		{"thr-idle", rolloutIdle, "/work/repo", "Idle Thread", 0, "main", "", "", nowMs, "Done"},
		{"thr-missing", missingRollout, "/work/repo", "Missing Rollout", 0, "main", "", "", nowMs, "Unknown"},
		{"thr-historical", "", "/work/repo", "Historical Thread", 0, "main", "", "", nowMs, "Old"},
	})

	lockDir := filepath.Join(codexHome, "thread-writer-locks")
	// Add a dotfile lock that must be skipped.
	if err := os.MkdirAll(lockDir, 0o755); err != nil {
		t.Fatal(err)
	}
	relDot, err := acquireExclusiveFlock(filepath.Join(lockDir, ".coordination.lock"))
	if err != nil {
		t.Fatalf("acquire dotfile flock: %v", err)
	}
	defer relDot()

	relRunning, err := acquireExclusiveFlock(filepath.Join(lockDir, "thr-running.lock"))
	if err != nil {
		t.Fatalf("acquire running flock: %v", err)
	}
	defer relRunning()

	relIdle, err := acquireExclusiveFlock(filepath.Join(lockDir, "thr-idle.lock"))
	if err != nil {
		t.Fatalf("acquire idle flock: %v", err)
	}
	defer relIdle()

	relMissing, err := acquireExclusiveFlock(filepath.Join(lockDir, "thr-missing.lock"))
	if err != nil {
		t.Fatalf("acquire missing flock: %v", err)
	}
	defer relMissing()

	if _, err := SyncAll(ctx, st, SyncOptions{}); err != nil {
		t.Fatalf("SyncAll failed: %v", err)
	}

	// Verify Case 1: held flock + function_call -> attached / running / codex_writer_lock+rollout_tail
	sRun, err := st.GetSession(ctx, "lap://codex/thr-running")
	if err != nil {
		t.Fatalf("get thr-running: %v", err)
	}
	cRun := mustParseCaps(t, sRun.CapabilitiesJSON)
	if sRun.Ownership != "attached" || sRun.Status != "running" || cRun["lifecycleState"] != "running" || cRun["statusSource"] != "codex_writer_lock+rollout_tail" {
		t.Fatalf("case 1 mismatch: ownership=%s status=%s caps=%v", sRun.Ownership, sRun.Status, cRun)
	}

	// Verify Case 2: held flock + task_complete -> attached / idle / lifecycleState=idle
	sIdle, err := st.GetSession(ctx, "lap://codex/thr-idle")
	if err != nil {
		t.Fatalf("get thr-idle: %v", err)
	}
	cIdle := mustParseCaps(t, sIdle.CapabilitiesJSON)
	if sIdle.Ownership != "attached" || sIdle.Status != "idle" || cIdle["lifecycleState"] != "idle" || cIdle["statusSource"] != "codex_writer_lock+rollout_tail" {
		t.Fatalf("case 2 mismatch: ownership=%s status=%s caps=%v", sIdle.Ownership, sIdle.Status, cIdle)
	}

	// Verify Case 3: held flock + missing rollout -> attached / idle / lifecycleState=unknown (NEVER running)
	sMiss, err := st.GetSession(ctx, "lap://codex/thr-missing")
	if err != nil {
		t.Fatalf("get thr-missing: %v", err)
	}
	cMiss := mustParseCaps(t, sMiss.CapabilitiesJSON)
	if sMiss.Ownership != "attached" || sMiss.Status != "idle" || cMiss["lifecycleState"] != "unknown" || cMiss["statusSource"] != "codex_writer_lock" {
		t.Fatalf("case 3 mismatch: ownership=%s status=%s caps=%v", sMiss.Ownership, sMiss.Status, cMiss)
	}

	// Verify Case 5: fastDiscoverCodex parity with SyncAll.
	fastList := fastDiscoverCodex(ctx, 50)
	fastByURI := map[string]store.Session{}
	for _, s := range fastList {
		fastByURI[s.SessionURI] = s
	}
	for _, want := range []*store.Session{sRun, sIdle, sMiss} {
		got, ok := fastByURI[want.SessionURI]
		if !ok {
			t.Fatalf("fastDiscoverCodex missing %s", want.SessionURI)
		}
		gotCaps := mustParseCaps(t, got.CapabilitiesJSON)
		wantCaps := mustParseCaps(t, want.CapabilitiesJSON)
		if got.Status != want.Status || got.Ownership != want.Ownership || gotCaps["lifecycleState"] != wantCaps["lifecycleState"] || gotCaps["statusSource"] != wantCaps["statusSource"] {
			t.Fatalf("fastDiscoverCodex parity mismatch for %s: got=%s/%s/%v want=%s/%s/%v",
				want.SessionURI, got.Ownership, got.Status, gotCaps, want.Ownership, want.Status, wantCaps)
		}
	}
}

func TestCodexLockReleaseReconciledOnUnchangedSQLiteAndRefresh(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("OS-kernel flock writer locks are Unix-only")
	}
	codexHome, _, _, _, st := setupIsolatedEnv(t)
	ctx := context.Background()

	sessDir := filepath.Join(codexHome, "sessions", "2026", "12", "06")
	if err := os.MkdirAll(sessDir, 0o755); err != nil {
		t.Fatal(err)
	}
	r1 := filepath.Join(sessDir, "r1.jsonl")
	r2 := filepath.Join(sessDir, "r2.jsonl")
	runningLine := `{"timestamp":"2026-12-06T08:00:01Z","type":"response_item","payload":{"type":"function_call","name":"shell","call_id":"c1","arguments":"{}"}}` + "\n"
	if err := os.WriteFile(r1, []byte(runningLine), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(r2, []byte(runningLine), 0o644); err != nil {
		t.Fatal(err)
	}

	nowMs := time.Now().UnixMilli()
	seedCodexStateDB(t, codexHome, [][]any{
		{"thr-sync-rel", r1, "/work/repo", "Sync Release", 0, "main", "", "", nowMs, "Working"},
		{"thr-refresh-rel", r2, "/work/repo", "Refresh Release", 0, "main", "", "", nowMs, "Working"},
	})

	lockDir := filepath.Join(codexHome, "thread-writer-locks")
	rel1, err := acquireExclusiveFlock(filepath.Join(lockDir, "thr-sync-rel.lock"))
	if err != nil {
		t.Fatalf("acquire lock 1: %v", err)
	}
	rel2, err := acquireExclusiveFlock(filepath.Join(lockDir, "thr-refresh-rel.lock"))
	if err != nil {
		rel1()
		t.Fatalf("acquire lock 2: %v", err)
	}

	// Initial SyncAll caches state_5.sqlite signature and records both as running.
	if _, err := SyncAll(ctx, st, SyncOptions{}); err != nil {
		rel1()
		rel2()
		t.Fatalf("initial SyncAll: %v", err)
	}
	for _, id := range []string{"thr-sync-rel", "thr-refresh-rel"} {
		s, err := st.GetSession(ctx, "lap://codex/"+id)
		if err != nil || s.Status != "running" || s.Ownership != "attached" {
			rel1()
			rel2()
			t.Fatalf("expected %s attached/running before release, got %+v err=%v", id, s, err)
		}
	}

	// Case 4a: Release lock 1 WITHOUT modifying state_5.sqlite -> next SyncAll must immediately transition to observed/stopped/terminal.
	rel1()
	if _, err := SyncAll(ctx, st, SyncOptions{}); err != nil {
		rel2()
		t.Fatalf("second SyncAll: %v", err)
	}
	s1, err := st.GetSession(ctx, "lap://codex/thr-sync-rel")
	if err != nil {
		rel2()
		t.Fatalf("get thr-sync-rel: %v", err)
	}
	c1 := mustParseCaps(t, s1.CapabilitiesJSON)
	if s1.Ownership != "observed" || s1.Status != "stopped" || c1["lifecycleState"] != "terminal" {
		rel2()
		t.Fatalf("expected SyncAll lock release -> observed/stopped/terminal, got %s/%s caps=%v", s1.Ownership, s1.Status, c1)
	}

	// Case 4b: Release lock 2 WITHOUT modifying state_5.sqlite -> RefreshSession must immediately transition to observed/stopped/terminal.
	rel2()
	s2, err := RefreshSession(ctx, st, "lap://codex/thr-refresh-rel")
	if err != nil {
		t.Fatalf("RefreshSession thr-refresh-rel: %v", err)
	}
	c2 := mustParseCaps(t, s2.CapabilitiesJSON)
	if s2.Ownership != "observed" || s2.Status != "stopped" || c2["lifecycleState"] != "terminal" {
		t.Fatalf("expected RefreshSession lock release -> observed/stopped/terminal, got %s/%s caps=%v", s2.Ownership, s2.Status, c2)
	}
}

func TestAntigravityLifecycleTruthAndReconciliation(t *testing.T) {
	_, _, _, _, st := setupIsolatedEnv(t)
	agyBase := t.TempDir()
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyBase)
	ctx := context.Background()

	appRoot := filepath.Join(agyBase, "antigravity")
	dbPath := filepath.Join(appRoot, "conversation_summaries.db")
	db := createTestAntigravityDB(t, dbPath)

	freshTime := time.Now().UTC().Format(time.RFC3339)
	_, err := db.Exec(`
INSERT INTO conversation_summaries (conversation_id, title, preview, last_modified_time, workspace_uris, status, source, project_id, agent_name, parent_conversation_id, not_fully_idle, killed)
VALUES
  ('sub-done-now', 'Done Subagent', 'Done', ?, '["file:///work/repo"]', 'CASCADE_RUN_STATUS_RUNNING', 'app', 'p1', 'worker', 'parent-1', 1, 0),
  ('sub-live-sync', 'Live Subagent Sync', 'Working', ?, '["file:///work/repo"]', 'CASCADE_RUN_STATUS_RUNNING', 'app', 'p1', 'worker', 'parent-1', 1, 0),
  ('sub-live-refresh', 'Live Subagent Refresh', 'Working', ?, '["file:///work/repo"]', 'CASCADE_RUN_STATUS_RUNNING', 'app', 'p1', 'worker', 'parent-1', 1, 0),
  ('top-idle', 'Top Level Idle', 'Reply sent', ?, '["file:///work/repo"]', 'CASCADE_RUN_STATUS_RUNNING', 'app', 'p1', 'default', '', 1, 0),
  ('top-no-transcript', 'No Transcript', 'Ghost active', ?, '["file:///work/repo"]', 'CASCADE_RUN_STATUS_RUNNING', 'app', 'p1', 'default', '', 1, 0);
`, freshTime, freshTime, freshTime, freshTime, freshTime)
	if err != nil {
		_ = db.Close()
		t.Fatalf("seed antigravity db: %v", err)
	}
	_ = db.Close()

	writeTranscript := func(convID, body string) string {
		p := filepath.Join(appRoot, "brain", convID, ".system_generated", "logs", "transcript.jsonl")
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}

	donePlannerLine := `{"step_index":2,"type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-06T08:00:05Z","content":"All done","tool_calls":[]}` + "\n"
	genericLine := `{"step_index":1,"type":"GENERIC","status":"DONE","created_at":"2026-12-06T08:00:02Z","content":"tool output"}` + "\n"

	// Case 6: Subagent with terminal PLANNER_RESPONSE (DONE, no tool_calls).
	writeTranscript("sub-done-now", genericLine+donePlannerLine)
	// Case 7a & 7b: Subagents starting with GENERIC tail (running).
	subSyncPath := writeTranscript("sub-live-sync", genericLine)
	subRefreshPath := writeTranscript("sub-live-refresh", genericLine)
	// Case 8: Top-level conversation with terminal PLANNER_RESPONSE (DONE, no tool_calls).
	writeTranscript("top-idle", genericLine+donePlannerLine)
	// Case 9: top-no-transcript has NO transcript file at all.

	// First SyncAll caches conversation_summaries.db signature.
	if _, err := SyncAll(ctx, st, SyncOptions{}); err != nil {
		t.Fatalf("SyncAll failed: %v", err)
	}

	// Verify Case 6: subagent with PLANNER_RESPONSE (DONE, no tool_calls) -> IMMEDIATELY stopped/observed/terminal.
	s6, err := st.GetSession(ctx, "lap://antigravity/sub-done-now")
	if err != nil {
		t.Fatalf("get sub-done-now: %v", err)
	}
	c6 := mustParseCaps(t, s6.CapabilitiesJSON)
	if s6.Status != "stopped" || s6.Ownership != "observed" || c6["lifecycleState"] != "terminal" || c6["statusSource"] != "antigravity_transcript_tail" {
		t.Fatalf("case 6 mismatch: status=%s ownership=%s caps=%v", s6.Status, s6.Ownership, c6)
	}

	// Verify Case 8: top-level conversation with PLANNER_RESPONSE (DONE, no tool_calls) -> idle/observed/idle.
	s8, err := st.GetSession(ctx, "lap://antigravity/top-idle")
	if err != nil {
		t.Fatalf("get top-idle: %v", err)
	}
	c8 := mustParseCaps(t, s8.CapabilitiesJSON)
	if s8.Status != "idle" || s8.Ownership != "observed" || c8["lifecycleState"] != "idle" || c8["statusSource"] != "antigravity_transcript_tail" {
		t.Fatalf("case 8 mismatch: status=%s ownership=%s caps=%v", s8.Status, s8.Ownership, c8)
	}

	// Verify Case 9: DB not_fully_idle=1 with NO transcript file (even fresh last_modified_time) -> idle/unknown/antigravity_db_unverified.
	s9, err := st.GetSession(ctx, "lap://antigravity/top-no-transcript")
	if err != nil {
		t.Fatalf("get top-no-transcript: %v", err)
	}
	c9 := mustParseCaps(t, s9.CapabilitiesJSON)
	if s9.Status != "idle" || s9.Ownership != "observed" || c9["lifecycleState"] != "unknown" || c9["statusSource"] != "antigravity_db_unverified" {
		t.Fatalf("case 9 mismatch: status=%s ownership=%s caps=%v", s9.Status, s9.Ownership, c9)
	}

	// Verify Case 10: fastDiscoverAntigravity parity with SyncAll.
	fastList := fastDiscoverAntigravity(ctx, 50)
	fastByURI := map[string]store.Session{}
	for _, s := range fastList {
		fastByURI[s.SessionURI] = s
	}
	for _, want := range []*store.Session{s6, s8, s9} {
		got, ok := fastByURI[want.SessionURI]
		if !ok {
			t.Fatalf("fastDiscoverAntigravity missing %s", want.SessionURI)
		}
		gotCaps := mustParseCaps(t, got.CapabilitiesJSON)
		wantCaps := mustParseCaps(t, want.CapabilitiesJSON)
		if got.Status != want.Status || got.Ownership != want.Ownership || gotCaps["lifecycleState"] != wantCaps["lifecycleState"] || gotCaps["statusSource"] != wantCaps["statusSource"] {
			t.Fatalf("fastDiscoverAntigravity parity mismatch for %s: got=%s/%s/%v want=%s/%s/%v",
				want.SessionURI, got.Ownership, got.Status, gotCaps, want.Ownership, want.Status, wantCaps)
		}
	}

	// Confirm both live subagents started as running.
	for _, id := range []string{"sub-live-sync", "sub-live-refresh"} {
		s, err := st.GetSession(ctx, "lap://antigravity/"+id)
		if err != nil || s.Status != "running" {
			t.Fatalf("expected %s running initially, got %+v err=%v", id, s, err)
		}
	}

	// Case 7a: Append final PLANNER_RESPONSE to sub-live-sync WITHOUT touching conversation_summaries.db -> next SyncAll transitions to stopped/terminal.
	f1, err := os.OpenFile(subSyncPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f1.WriteString(donePlannerLine); err != nil {
		_ = f1.Close()
		t.Fatal(err)
	}
	_ = f1.Close()

	if _, err := SyncAll(ctx, st, SyncOptions{}); err != nil {
		t.Fatalf("second SyncAll failed: %v", err)
	}
	s7a, err := st.GetSession(ctx, "lap://antigravity/sub-live-sync")
	if err != nil {
		t.Fatalf("get sub-live-sync: %v", err)
	}
	c7a := mustParseCaps(t, s7a.CapabilitiesJSON)
	if s7a.Status != "stopped" || s7a.Ownership != "observed" || c7a["lifecycleState"] != "terminal" {
		t.Fatalf("case 7a (SyncAll) mismatch: status=%s ownership=%s caps=%v", s7a.Status, s7a.Ownership, c7a)
	}

	// Case 7b: Append final PLANNER_RESPONSE to sub-live-refresh WITHOUT touching conversation_summaries.db -> RefreshSession transitions to stopped/terminal.
	f2, err := os.OpenFile(subRefreshPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f2.WriteString(donePlannerLine); err != nil {
		_ = f2.Close()
		t.Fatal(err)
	}
	_ = f2.Close()

	s7b, err := RefreshSession(ctx, st, "lap://antigravity/sub-live-refresh")
	if err != nil {
		t.Fatalf("RefreshSession sub-live-refresh: %v", err)
	}
	c7b := mustParseCaps(t, s7b.CapabilitiesJSON)
	if s7b.Status != "stopped" || s7b.Ownership != "observed" || c7b["lifecycleState"] != "terminal" {
		t.Fatalf("case 7b (RefreshSession) mismatch: status=%s ownership=%s caps=%v", s7b.Status, s7b.Ownership, c7b)
	}
}
