package indexer

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func writeAntigravityTranscriptLines(t *testing.T, path string, lines []string, appendMode bool) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	flags := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
	if appendMode {
		flags = os.O_CREATE | os.O_WRONLY | os.O_APPEND
	}
	f, err := os.OpenFile(path, flags, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, ln := range lines {
		if _, err := f.WriteString(ln + "\n"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestAntigravityAppShadowDoesNotCorruptLiveCLISession(t *testing.T) {
	_, _, _, _, st := setupIsolatedEnv(t)
	agyBase := t.TempDir()
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyBase)
	ctx := context.Background()

	const convID = "c9d7d6c7-1111-2222-3333-444455556666"
	const uri = "lap://antigravity/" + convID

	appRoot := filepath.Join(agyBase, "antigravity")
	cliRoot := filepath.Join(agyBase, "antigravity-cli")
	appDBPath := filepath.Join(appRoot, "conversation_summaries.db")
	cliDBPath := filepath.Join(cliRoot, "conversation_summaries.db")

	// Seed App DB with a stale IDLE shadow mirror of the CLI trajectory (no transcript under appRoot).
	appDB := createTestAntigravityDB(t, appDBPath)
	_, err := appDB.Exec(`
INSERT INTO conversation_summaries (conversation_id, title, preview, last_modified_time, workspace_uris, status, source, not_fully_idle, killed)
VALUES (?, 'Shadow Title', 'Stale preview', '2026-12-07 08:05:00+00:00', '["file:///Users/demo/repo"]', 'CASCADE_RUN_STATUS_IDLE', 'CORTEX_TRAJECTORY_SOURCE_CLI', 0, 0);
`, convID)
	if err != nil {
		t.Fatalf("seed app shadow db: %v", err)
	}
	_ = appDB.Close()

	// Seed CLI DB with the real live RUNNING row and real transcript.jsonl.
	cliDB := createTestAntigravityDB(t, cliDBPath)
	_, err = cliDB.Exec(`
INSERT INTO conversation_summaries (conversation_id, title, preview, last_modified_time, workspace_uris, status, source, not_fully_idle, killed)
VALUES (?, 'Live CLI Task', 'Working on fix', '2026-12-07 08:04:00+00:00', '["file:///Users/demo/repo"]', 'CASCADE_RUN_STATUS_RUNNING', 'CORTEX_TRAJECTORY_SOURCE_CLI', 1, 0);
`, convID)
	if err != nil {
		t.Fatalf("seed cli live db: %v", err)
	}
	_ = cliDB.Close()

	cliTranscript := filepath.Join(cliRoot, "brain", convID, ".system_generated", "logs", "transcript.jsonl")
	writeAntigravityTranscriptLines(t, cliTranscript, []string{
		`{"step_index":0,"type":"USER_INPUT","status":"DONE","created_at":"2026-12-07T08:01:00Z","content":"Fix the shadow bug"}`,
		`{"step_index":1,"type":"PLANNER_RESPONSE","status":"RUNNING","created_at":"2026-12-07T08:02:00Z","content":"Checking files","tool_calls":[{"name":"read_file","args":{"path":"/Users/demo/repo/main.go"}}]}`,
	}, false)

	assertHealthy := func(label string, sess *store.Session) {
		t.Helper()
		if sess.Status != "running" {
			t.Fatalf("%s: expected status=running, got %q (caps=%s)", label, sess.Status, sess.CapabilitiesJSON)
		}
		caps := parseCapsMap(sess.CapabilitiesJSON)
		if got := stringFromMap(caps, "surface"); got != "cli" {
			t.Fatalf("%s: expected surface=cli, got %q", label, got)
		}
		if got := stringFromMap(caps, "transcriptPath"); got != cliTranscript {
			t.Fatalf("%s: expected transcriptPath=%q, got %q", label, cliTranscript, got)
		}
	}

	// 1. SyncAll should ignore the app shadow and preserve live CLI state + events.
	if _, err := SyncAll(ctx, st, SyncOptions{MaxFilesPerDriver: 10}); err != nil {
		t.Fatalf("SyncAll: %v", err)
	}
	sess, err := st.GetSession(ctx, uri)
	if err != nil {
		t.Fatalf("GetSession after SyncAll: %v", err)
	}
	assertHealthy("SyncAll", sess)
	evs, err := st.ListTranscriptEvents(ctx, uri)
	if err != nil || len(evs) != 3 {
		t.Fatalf("expected 3 events after SyncAll, got len=%d err=%v", len(evs), err)
	}

	// 2. FastDiscoverRecentSessions must also ignore the app shadow row.
	fastSessions, _, _, err := FastDiscoverRecentSessions(ctx, store.SessionFilter{
		Driver:     "antigravity",
		IncludeAll: true,
		Limit:      20,
	})
	if err != nil {
		t.Fatalf("FastDiscoverRecentSessions: %v", err)
	}
	var foundFast *store.Session
	for i := range fastSessions {
		if fastSessions[i].SessionURI == uri {
			foundFast = &fastSessions[i]
			break
		}
	}
	if foundFast == nil {
		t.Fatalf("FastDiscoverRecentSessions did not return %s", uri)
	}
	assertHealthy("FastDiscoverRecentSessions", foundFast)

	// 3. RefreshSession must pick the authoritative CLI row and keep status=running.
	refreshed, err := RefreshSession(ctx, st, uri)
	if err != nil {
		t.Fatalf("RefreshSession: %v", err)
	}
	assertHealthy("RefreshSession", refreshed)

	// 4. Touch/update the App DB again with an even newer timestamp & IDLE status;
	// subsequent SyncAll + RefreshSession must NOT overwrite surface/transcriptPath/status.
	appDB2, err := sql.Open("sqlite", appDBPath)
	if err != nil {
		t.Fatalf("reopen app db: %v", err)
	}
	_, err = appDB2.Exec(`UPDATE conversation_summaries SET last_modified_time = '2026-12-07 08:10:00+00:00', status = 'CASCADE_RUN_STATUS_IDLE', not_fully_idle = 0 WHERE conversation_id = ?`, convID)
	_ = appDB2.Close()
	if err != nil {
		t.Fatalf("update app shadow db: %v", err)
	}
	future := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(appDBPath, future, future)

	if _, err := SyncAll(ctx, st, SyncOptions{MaxFilesPerDriver: 10}); err != nil {
		t.Fatalf("second SyncAll: %v", err)
	}
	sessAfterTouch, err := st.GetSession(ctx, uri)
	if err != nil {
		t.Fatalf("GetSession after app DB update: %v", err)
	}
	assertHealthy("SyncAll after app DB update", sessAfterTouch)

	refreshed2, err := RefreshSession(ctx, st, uri)
	if err != nil {
		t.Fatalf("second RefreshSession: %v", err)
	}
	assertHealthy("RefreshSession after app DB update", refreshed2)
}

func TestAntigravityManagedIncrementalIndexingAndCursorIsolation(t *testing.T) {
	_, _, _, _, st := setupIsolatedEnv(t)
	agyBase := t.TempDir()
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyBase)
	ctx := context.Background()

	const nativeConvID = "conv-native-live-1"
	const nativeURI = "lap://antigravity/" + nativeConvID
	const managedURI = "lap://antigravity/sess-managed-1"

	cliRoot := filepath.Join(agyBase, "antigravity-cli")
	transcriptPath := filepath.Join(cliRoot, "brain", nativeConvID, ".system_generated", "logs", "transcript.jsonl")

	// Initial 4 events: USER_INPUT (1) + PLANNER_RESPONSE content & tool_call (2) + GENERIC (1) = 4 events.
	writeAntigravityTranscriptLines(t, transcriptPath, []string{
		`{"step_index":0,"type":"USER_INPUT","status":"DONE","created_at":"2026-12-07T08:00:01Z","content":"Initial user prompt"}`,
		`{"step_index":1,"type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-07T08:00:02Z","content":"Inspecting codebase","tool_calls":[{"name":"read_file","args":{"path":"/repo/a.go"}}]}`,
		`{"step_index":2,"type":"GENERIC","status":"DONE","created_at":"2026-12-07T08:00:03Z","content":"file contents"}`,
	}, false)

	// Seed managed session bound to the native conversation + native session.
	managedCaps, _ := json.Marshal(map[string]any{
		"surface":              "cli",
		"nativeConversationId": nativeConvID,
		"nativeSessionUri":     nativeURI,
		"transcriptPath":       transcriptPath,
	})
	managedSess := &store.Session{
		SessionURI:       managedURI,
		Driver:           "antigravity",
		Ownership:        "managed",
		Status:           "running",
		CapabilitiesJSON: string(managedCaps),
		UpdatedAt:        time.Now().UnixMilli(),
	}
	if err := st.UpsertSession(ctx, managedSess); err != nil {
		t.Fatalf("upsert managed session: %v", err)
	}

	// Verify SessionSummary exposes nativeSessionUri.
	summary := store.SummarizeSession(*managedSess)
	if summary.NativeSessionURI != nativeURI {
		t.Fatalf("expected summary.NativeSessionURI=%q, got %q", nativeURI, summary.NativeSessionURI)
	}

	nativeCaps, _ := json.Marshal(map[string]any{
		"surface":        "cli",
		"transcriptPath": transcriptPath,
	})
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       nativeURI,
		Driver:           "antigravity",
		Ownership:        "attached",
		Status:           "running",
		CapabilitiesJSON: string(nativeCaps),
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("upsert native session: %v", err)
	}

	// First EnsureSessionIndexed on managed session -> 4 events.
	if err := EnsureSessionIndexed(ctx, st, managedURI); err != nil {
		t.Fatalf("EnsureSessionIndexed(managed) #1: %v", err)
	}
	managedEvs1, err := st.ListTranscriptEvents(ctx, managedURI)
	if err != nil || len(managedEvs1) != 4 {
		t.Fatalf("expected 4 events on managed session, got %d (err=%v)", len(managedEvs1), err)
	}

	// Append 3 more events: PLANNER_RESPONSE content & tool_call (2) + GENERIC (1) = 3 events (total 7).
	writeAntigravityTranscriptLines(t, transcriptPath, []string{
		`{"step_index":3,"type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-07T08:00:04Z","content":"Editing file","tool_calls":[{"name":"edit_file","args":{"path":"/repo/a.go"}}]}`,
		`{"step_index":4,"type":"GENERIC","status":"DONE","created_at":"2026-12-07T08:00:05Z","content":"edit applied"}`,
	}, true)

	// Index BOTH native and managed sessions: cursors must be completely isolated.
	if err := EnsureSessionIndexed(ctx, st, nativeURI); err != nil {
		t.Fatalf("EnsureSessionIndexed(native): %v", err)
	}
	if err := EnsureSessionIndexed(ctx, st, managedURI); err != nil {
		t.Fatalf("EnsureSessionIndexed(managed) #2: %v", err)
	}

	nativeEvs, err := st.ListTranscriptEvents(ctx, nativeURI)
	if err != nil || len(nativeEvs) != 7 {
		t.Fatalf("expected 7 events on native session, got %d (err=%v)", len(nativeEvs), err)
	}
	managedEvs2, err := st.ListTranscriptEvents(ctx, managedURI)
	if err != nil || len(managedEvs2) != 7 {
		t.Fatalf("expected 7 events on managed session after incremental append, got %d (err=%v)", len(managedEvs2), err)
	}

	// Append 1 more event and verify RefreshSession on managed session picks it up too.
	writeAntigravityTranscriptLines(t, transcriptPath, []string{
		`{"step_index":5,"type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-07T08:00:06Z","content":"All done"}`,
	}, true)
	if _, err := RefreshSession(ctx, st, managedURI); err != nil {
		t.Fatalf("RefreshSession(managed): %v", err)
	}
	managedEvs3, err := st.ListTranscriptEvents(ctx, managedURI)
	if err != nil || len(managedEvs3) != 8 {
		t.Fatalf("expected 8 events on managed session after RefreshSession, got %d (err=%v)", len(managedEvs3), err)
	}
}

func TestResolveAntigravityTranscriptPathSelfHealing(t *testing.T) {
	_, _, _, _, st := setupIsolatedEnv(t)
	agyBase := t.TempDir()
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyBase)
	ctx := context.Background()

	appRoot := filepath.Join(agyBase, "antigravity")
	cliRoot := filepath.Join(agyBase, "antigravity-cli")

	const convEnsure = "conv-heal-ensure"
	const uriEnsure = "lap://antigravity/" + convEnsure
	cliTranscriptEnsure := filepath.Join(cliRoot, "brain", convEnsure, ".system_generated", "logs", "transcript.jsonl")
	staleAppPathEnsure := filepath.Join(appRoot, "brain", convEnsure, ".system_generated", "logs", "transcript.jsonl")

	writeAntigravityTranscriptLines(t, cliTranscriptEnsure, []string{
		`{"step_index":0,"type":"USER_INPUT","status":"DONE","created_at":"2026-12-07T08:00:01Z","content":"Heal ensure"}`,
	}, false)

	// Verify ResolveAntigravityTranscriptPath directly.
	gotPath, gotSurface := ResolveAntigravityTranscriptPath(uriEnsure)
	if gotPath != cliTranscriptEnsure || gotSurface != "cli" {
		t.Fatalf("ResolveAntigravityTranscriptPath(%q) = (%q, %q), want (%q, %q)", uriEnsure, gotPath, gotSurface, cliTranscriptEnsure, "cli")
	}

	// Seed session with stale app path & surface.
	staleCapsEnsure, _ := json.Marshal(map[string]any{
		"surface":        "app",
		"transcriptPath": staleAppPathEnsure,
	})
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       uriEnsure,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "stopped",
		CapabilitiesJSON: string(staleCapsEnsure),
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("seed stale ensure session: %v", err)
	}

	if err := EnsureSessionIndexed(ctx, st, uriEnsure); err != nil {
		t.Fatalf("EnsureSessionIndexed: %v", err)
	}
	healedEnsure, err := st.GetSession(ctx, uriEnsure)
	if err != nil {
		t.Fatalf("get healed ensure session: %v", err)
	}
	ensureCaps := parseCapsMap(healedEnsure.CapabilitiesJSON)
	if stringFromMap(ensureCaps, "transcriptPath") != cliTranscriptEnsure {
		t.Fatalf("expected healed transcriptPath=%q, got %q", cliTranscriptEnsure, stringFromMap(ensureCaps, "transcriptPath"))
	}
	if stringFromMap(ensureCaps, "surface") != "cli" {
		t.Fatalf("expected healed surface=cli, got %q", stringFromMap(ensureCaps, "surface"))
	}
	evsEnsure, _ := st.ListTranscriptEvents(ctx, uriEnsure)
	if len(evsEnsure) != 1 {
		t.Fatalf("expected 1 indexed event after EnsureSessionIndexed self-heal, got %d", len(evsEnsure))
	}

	// Now test RefreshSession self-healing with CLI DB row + stale app capabilities in state.db.
	const convRefresh = "conv-heal-refresh"
	const uriRefresh = "lap://antigravity/" + convRefresh
	cliTranscriptRefresh := filepath.Join(cliRoot, "brain", convRefresh, ".system_generated", "logs", "transcript.jsonl")
	staleAppPathRefresh := filepath.Join(appRoot, "brain", convRefresh, ".system_generated", "logs", "transcript.jsonl")

	writeAntigravityTranscriptLines(t, cliTranscriptRefresh, []string{
		`{"step_index":0,"type":"USER_INPUT","status":"DONE","created_at":"2026-12-07T08:00:01Z","content":"Heal refresh"}`,
		`{"step_index":1,"type":"PLANNER_RESPONSE","status":"RUNNING","created_at":"2026-12-07T08:00:02Z","content":"Running now","tool_calls":[{"name":"run_command","args":{"cmd":"ls"}}]}`,
	}, false)

	cliDB := createTestAntigravityDB(t, filepath.Join(cliRoot, "conversation_summaries.db"))
	_, err = cliDB.Exec(`
INSERT INTO conversation_summaries (conversation_id, title, preview, last_modified_time, workspace_uris, status, source, not_fully_idle, killed)
VALUES (?, 'Heal Refresh', 'Running', '2026-12-07 08:00:02+00:00', '["file:///Users/demo/repo"]', 'CASCADE_RUN_STATUS_RUNNING', 'CORTEX_TRAJECTORY_SOURCE_CLI', 1, 0);
`, convRefresh)
	if err != nil {
		t.Fatalf("seed cli db for refresh heal: %v", err)
	}
	_ = cliDB.Close()

	staleCapsRefresh, _ := json.Marshal(map[string]any{
		"surface":        "app",
		"transcriptPath": staleAppPathRefresh,
	})
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       uriRefresh,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "stopped",
		CapabilitiesJSON: string(staleCapsRefresh),
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("seed stale refresh session: %v", err)
	}

	refreshed, err := RefreshSession(ctx, st, uriRefresh)
	if err != nil {
		t.Fatalf("RefreshSession: %v", err)
	}
	refreshCaps := parseCapsMap(refreshed.CapabilitiesJSON)
	if stringFromMap(refreshCaps, "transcriptPath") != cliTranscriptRefresh {
		t.Fatalf("expected RefreshSession healed transcriptPath=%q, got %q", cliTranscriptRefresh, stringFromMap(refreshCaps, "transcriptPath"))
	}
	if stringFromMap(refreshCaps, "surface") != "cli" {
		t.Fatalf("expected RefreshSession healed surface=cli, got %q", stringFromMap(refreshCaps, "surface"))
	}
	if refreshed.Status != "running" {
		t.Fatalf("expected RefreshSession status=running, got %q", refreshed.Status)
	}
	evsRefresh, _ := st.ListTranscriptEvents(ctx, uriRefresh)
	if len(evsRefresh) != 3 {
		t.Fatalf("expected 3 indexed events after RefreshSession self-heal, got %d", len(evsRefresh))
	}
}

func TestRefreshAntigravitySession_DoesNotRescanUnrelatedSessions(t *testing.T) {
	_, _, _, _, st := setupIsolatedEnv(t)
	agyBase := t.TempDir()
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyBase)
	ctx := context.Background()

	appRoot := filepath.Join(agyBase, "antigravity")
	targetConv := "conv-target-single"
	unrelatedConv := "conv-unrelated-bulk"
	targetURI := "lap://antigravity/" + targetConv
	unrelatedURI := "lap://antigravity/" + unrelatedConv

	targetTranscript := filepath.Join(appRoot, "brain", targetConv, ".system_generated", "logs", "transcript.jsonl")
	writeAntigravityTranscriptLines(t, targetTranscript, []string{
		`{"step_index":0,"type":"USER_INPUT","status":"DONE","created_at":"2026-12-08T10:00:01Z","content":"Target prompt"}`,
		`{"step_index":1,"type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-08T10:00:02Z","content":"Target reply"}`,
	}, false)

	appDB := createTestAntigravityDB(t, filepath.Join(appRoot, "conversation_summaries.db"))
	_, err := appDB.Exec(`
INSERT INTO conversation_summaries (conversation_id, title, preview, last_modified_time, workspace_uris, status, source, not_fully_idle, killed)
VALUES
  (?, 'Target', 'Done', '2026-12-08 10:00:02+00:00', '["file:///tmp/ws"]', 'CASCADE_RUN_STATUS_IDLE', 'CORTEX_TRAJECTORY_SOURCE_IDE', 0, 0),
  (?, 'Unrelated', 'Running', '2026-12-08 10:00:02+00:00', '["file:///tmp/ws"]', 'CASCADE_RUN_STATUS_RUNNING', 'CORTEX_TRAJECTORY_SOURCE_IDE', 1, 0);
`, targetConv, unrelatedConv)
	if err != nil {
		t.Fatalf("seed app db: %v", err)
	}
	_ = appDB.Close()

	capsJSON, _ := json.Marshal(map[string]any{
		"surface":        "app",
		"transcriptPath": targetTranscript,
	})
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       targetURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "running",
		CapabilitiesJSON: string(capsJSON),
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("seed target session: %v", err)
	}

	refreshed, err := RefreshSession(ctx, st, targetURI)
	if err != nil {
		t.Fatalf("RefreshSession: %v", err)
	}
	if refreshed.Status != "stopped" {
		t.Fatalf("expected target session refreshed to stopped, got %q", refreshed.Status)
	}
	if _, err := st.GetSession(ctx, unrelatedURI); err == nil {
		t.Fatalf("RefreshSession(%s) must stay O(1) and not bulk-upsert unrelated session %s", targetURI, unrelatedURI)
	}
}
