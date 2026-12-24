package mcpserver

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func seedCodexRolloutFixture(t *testing.T, codexHome, sessionID, text string) {
	t.Helper()
	sessDir := filepath.Join(codexHome, "sessions", "2026", "12", "06")
	if err := os.MkdirAll(sessDir, 0o755); err != nil {
		t.Fatalf("mkdir codex sessions dir: %v", err)
	}
	rollout := filepath.Join(sessDir, "rollout-2026-12-06T08-00-00-"+sessionID+".jsonl")
	content := `{"type":"session_meta","payload":{"id":"` + sessionID + `","cwd":"/work/freshness"}}` + "\n" +
		`{"type":"response_item","payload":{"type":"message","role":"assistant","content":"` + text + `"}}` + "\n"
	if err := os.WriteFile(rollout, []byte(content), 0o644); err != nil {
		t.Fatalf("write codex rollout fixture: %v", err)
	}
}

func TestMCPFreshnessExternalLockContention(t *testing.T) {
	cs, st, tmp := setupMCPTestClient(t)
	ctx := context.Background()

	uri := "lap://codex/locked-sess-1"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       uri,
		Driver:           "codex",
		Ownership:        "observed",
		Status:           "idle",
		Cwd:              "/work/repo",
		CapabilitiesJSON: `{"title":"Locked session","lifecycleState":"unknown","statusSource":"transcript_mtime"}`,
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("upsert session: %v", err)
	}
	if err := st.InsertTranscriptEventsBatch(ctx, []*store.TranscriptEvent{
		{
			SessionURI:  uri,
			Seq:         1,
			Role:        "assistant",
			Kind:        "message",
			TextSnippet: "Investigating external lock freshness sentinel",
		},
	}); err != nil {
		t.Fatalf("insert event: %v", err)
	}

	lock, acquired := indexer.TryAcquireSyncLock(tmp)
	if !acquired {
		t.Fatalf("expected to acquire external sync.lock in %s", tmp)
	}
	defer lock.Release()

	// 1. agents_list JSON under external lock contention
	resListJSON, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "agents_list",
		Arguments: map[string]any{"format": "json"},
	})
	if err != nil || resListJSON.IsError {
		t.Fatalf("agents_list json failed: res=%+v err=%v", resListJSON, err)
	}
	var listParsed struct {
		Sessions   []store.SessionSummary `json:"sessions"`
		SyncStatus indexer.SyncSnapshot   `json:"syncStatus"`
	}
	if err := json.Unmarshal([]byte(firstText(t, resListJSON)), &listParsed); err != nil {
		t.Fatalf("unmarshal agents_list json: %v", err)
	}
	if listParsed.SyncStatus.Freshness != "unknown" && listParsed.SyncStatus.Freshness != "stale_cached" {
		t.Fatalf("expected freshness unknown|stale_cached under lock, got %+v", listParsed.SyncStatus)
	}
	if listParsed.SyncStatus.Coverage != "partial" && listParsed.SyncStatus.Coverage != "unknown" {
		t.Fatalf("expected coverage partial|unknown under lock, got %+v", listParsed.SyncStatus)
	}
	if !listParsed.SyncStatus.ExternalSyncLock {
		t.Fatalf("expected externalSyncLock=true under lock, got %+v", listParsed.SyncStatus)
	}
	if len(listParsed.Sessions) != 1 || listParsed.Sessions[0].LifecycleState != "unknown" || listParsed.Sessions[0].StatusSource != "transcript_mtime" {
		t.Fatalf("expected lifecycleState/statusSource surfaced on SessionSummary, got %+v", listParsed.Sessions)
	}

	// 2. agents_list Markdown under external lock contention
	resListMD, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "agents_list",
		Arguments: map[string]any{"format": "markdown"},
	})
	if err != nil || resListMD.IsError {
		t.Fatalf("agents_list markdown failed: res=%+v err=%v", resListMD, err)
	}
	listMD := firstText(t, resListMD)
	if !strings.Contains(listMD, "freshness=") || !strings.Contains(listMD, "coverage=") || !strings.Contains(listMD, "does not prove non-existence") {
		t.Fatalf("expected explicit freshness/coverage banner in agents_list markdown, got:\n%s", listMD)
	}
	if !strings.Contains(listMD, "(lifecycle:unknown)") {
		t.Fatalf("expected (lifecycle:unknown) annotation in agents_list markdown, got:\n%s", listMD)
	}

	// 3. sessions_search JSON & Markdown under external lock contention
	resSearchJSON, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "sessions_search",
		Arguments: map[string]any{"query": "freshness sentinel", "format": "json"},
	})
	if err != nil || resSearchJSON.IsError {
		t.Fatalf("sessions_search json failed: res=%+v err=%v", resSearchJSON, err)
	}
	var searchParsed struct {
		SyncStatus indexer.SyncSnapshot `json:"syncStatus"`
	}
	if err := json.Unmarshal([]byte(firstText(t, resSearchJSON)), &searchParsed); err != nil {
		t.Fatalf("unmarshal sessions_search json: %v", err)
	}
	if searchParsed.SyncStatus.Freshness != "unknown" && searchParsed.SyncStatus.Freshness != "stale_cached" {
		t.Fatalf("expected search freshness unknown|stale_cached under lock, got %+v", searchParsed.SyncStatus)
	}
	if searchParsed.SyncStatus.Coverage != "partial" && searchParsed.SyncStatus.Coverage != "unknown" {
		t.Fatalf("expected search coverage partial|unknown under lock, got %+v", searchParsed.SyncStatus)
	}
	if !searchParsed.SyncStatus.ExternalSyncLock {
		t.Fatalf("expected search externalSyncLock=true under lock, got %+v", searchParsed.SyncStatus)
	}

	resSearchMD, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "sessions_search",
		Arguments: map[string]any{"query": "freshness sentinel", "format": "markdown"},
	})
	if err != nil || resSearchMD.IsError {
		t.Fatalf("sessions_search markdown failed: res=%+v err=%v", resSearchMD, err)
	}
	searchMD := firstText(t, resSearchMD)
	if !strings.Contains(searchMD, "freshness=") || !strings.Contains(searchMD, "coverage=") || !strings.Contains(searchMD, "does not prove non-existence") {
		t.Fatalf("expected explicit freshness/coverage banner in sessions_search markdown, got:\n%s", searchMD)
	}
}

func TestMCPFreshnessNoSyncColdServer(t *testing.T) {
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()

	uri := "lap://codex/nosync-sess-1"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: uri,
		Driver:     "codex",
		Ownership:  "observed",
		Status:     "stopped",
		UpdatedAt:  time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("upsert session: %v", err)
	}
	if err := st.InsertTranscriptEventsBatch(ctx, []*store.TranscriptEvent{
		{
			SessionURI:  uri,
			Seq:         1,
			Role:        "user",
			Kind:        "message",
			TextSnippet: "Cold noSync query token",
		},
	}); err != nil {
		t.Fatalf("insert event: %v", err)
	}

	// agents_list with noSync=true on a cold server
	resList, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "agents_list",
		Arguments: map[string]any{"noSync": true, "format": "json"},
	})
	if err != nil || resList.IsError {
		t.Fatalf("agents_list noSync json failed: res=%+v err=%v", resList, err)
	}
	var listParsed struct {
		SyncStatus indexer.SyncSnapshot `json:"syncStatus"`
	}
	if err := json.Unmarshal([]byte(firstText(t, resList)), &listParsed); err != nil {
		t.Fatalf("unmarshal agents_list noSync: %v", err)
	}
	if listParsed.SyncStatus.State != "skipped_no_sync" || listParsed.SyncStatus.Freshness != "unknown" || listParsed.SyncStatus.Coverage != "unknown" {
		t.Fatalf("expected skipped_no_sync/unknown/unknown for cold noSync agents_list, got %+v", listParsed.SyncStatus)
	}

	// sessions_search with noSync=true on a cold server
	resSearch, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "sessions_search",
		Arguments: map[string]any{"query": "noSync query token", "noSync": true, "format": "json"},
	})
	if err != nil || resSearch.IsError {
		t.Fatalf("sessions_search noSync json failed: res=%+v err=%v", resSearch, err)
	}
	var searchParsed struct {
		SyncStatus indexer.SyncSnapshot `json:"syncStatus"`
	}
	if err := json.Unmarshal([]byte(firstText(t, resSearch)), &searchParsed); err != nil {
		t.Fatalf("unmarshal sessions_search noSync: %v", err)
	}
	if searchParsed.SyncStatus.State != "skipped_no_sync" || searchParsed.SyncStatus.Freshness != "unknown" || searchParsed.SyncStatus.Coverage != "unknown" {
		t.Fatalf("expected skipped_no_sync/unknown/unknown for cold noSync sessions_search, got %+v", searchParsed.SyncStatus)
	}
}

func TestMCPFreshnessColdDirectFallbackAndCompletedSync(t *testing.T) {
	cs, _, tmp := setupMCPTestClient(t)
	ctx := context.Background()

	seedCodexRolloutFixture(t, filepath.Join(tmp, "codex"), "11112222-3333-4444-5555-666677778888", "Unique freshness fallback marker")

	// Hold sync.lock so the cold state.db stays at 0 rows and deterministically triggers direct fallback.
	lock, acquired := indexer.TryAcquireSyncLock(tmp)
	if !acquired {
		t.Fatalf("expected to acquire sync.lock")
	}

	// 1. Cold agents_list degrades to direct_source_fallback
	resColdList, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "agents_list",
		Arguments: map[string]any{"format": "json"},
	})
	if err != nil || resColdList.IsError {
		lock.Release()
		t.Fatalf("cold agents_list failed: res=%+v err=%v", resColdList, err)
	}
	var coldList struct {
		IndexMode  string                 `json:"indexMode"`
		Sessions   []store.SessionSummary `json:"sessions"`
		SyncStatus indexer.SyncSnapshot   `json:"syncStatus"`
	}
	if err := json.Unmarshal([]byte(firstText(t, resColdList)), &coldList); err != nil {
		lock.Release()
		t.Fatalf("unmarshal cold agents_list: %v", err)
	}
	if coldList.IndexMode != "direct_source_fallback" {
		lock.Release()
		t.Fatalf("expected indexMode=direct_source_fallback, got %q (sessions=%d, syncStatus=%+v)", coldList.IndexMode, len(coldList.Sessions), coldList.SyncStatus)
	}
	if coldList.SyncStatus.Freshness != "direct_fallback" || coldList.SyncStatus.Coverage != "partial" {
		lock.Release()
		t.Fatalf("expected direct_fallback/partial for cold agents_list, got %+v", coldList.SyncStatus)
	}

	// 2. Cold sessions_search degrades to direct fallback
	resColdSearch, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "sessions_search",
		Arguments: map[string]any{"query": "fallback marker", "format": "json"},
	})
	if err != nil || resColdSearch.IsError {
		lock.Release()
		t.Fatalf("cold sessions_search failed: res=%+v err=%v", resColdSearch, err)
	}
	var coldSearch struct {
		SearchMode string               `json:"searchMode"`
		Count      int                  `json:"count"`
		SyncStatus indexer.SyncSnapshot `json:"syncStatus"`
	}
	if err := json.Unmarshal([]byte(firstText(t, resColdSearch)), &coldSearch); err != nil {
		lock.Release()
		t.Fatalf("unmarshal cold sessions_search: %v", err)
	}
	if coldSearch.SearchMode == "fts5" || coldSearch.Count == 0 {
		lock.Release()
		t.Fatalf("expected fallback search hits on cold DB, got %+v", coldSearch)
	}
	if coldSearch.SyncStatus.Freshness != "direct_fallback" || coldSearch.SyncStatus.Coverage != "partial" {
		lock.Release()
		t.Fatalf("expected direct_fallback/partial for cold sessions_search, got %+v", coldSearch.SyncStatus)
	}

	// 3. Release external lock and allow a normal completed sync
	lock.Release()

	deadline := time.Now().Add(5 * time.Second)
	var freshList struct {
		SyncStatus indexer.SyncSnapshot `json:"syncStatus"`
	}
	for time.Now().Before(deadline) {
		resFresh, err := cs.CallTool(ctx, &mcp.CallToolParams{
			Name:      "agents_list",
			Arguments: map[string]any{"format": "json"},
		})
		if err != nil || resFresh.IsError {
			t.Fatalf("fresh agents_list failed: res=%+v err=%v", resFresh, err)
		}
		if err := json.Unmarshal([]byte(firstText(t, resFresh)), &freshList); err != nil {
			t.Fatalf("unmarshal fresh agents_list: %v", err)
		}
		if freshList.SyncStatus.State == "fresh" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if freshList.SyncStatus.State != "fresh" || freshList.SyncStatus.Freshness != "fresh" || freshList.SyncStatus.Coverage != "complete" {
		t.Fatalf("expected fresh/fresh/complete after completed sync, got %+v", freshList.SyncStatus)
	}

	resFreshMD, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "agents_list",
		Arguments: map[string]any{"format": "markdown"},
	})
	if err != nil || resFreshMD.IsError {
		t.Fatalf("fresh agents_list markdown failed: res=%+v err=%v", resFreshMD, err)
	}
	if strings.Contains(firstText(t, resFreshMD), "does not prove non-existence") {
		t.Fatalf("did not expect incomplete-index banner on fresh agents_list markdown, got:\n%s", firstText(t, resFreshMD))
	}

	resFreshSearch, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "sessions_search",
		Arguments: map[string]any{"query": "fallback marker", "format": "json"},
	})
	if err != nil || resFreshSearch.IsError {
		t.Fatalf("fresh sessions_search failed: res=%+v err=%v", resFreshSearch, err)
	}
	var freshSearch struct {
		SearchMode string               `json:"searchMode"`
		Count      int                  `json:"count"`
		SyncStatus indexer.SyncSnapshot `json:"syncStatus"`
	}
	if err := json.Unmarshal([]byte(firstText(t, resFreshSearch)), &freshSearch); err != nil {
		t.Fatalf("unmarshal fresh sessions_search: %v", err)
	}
	if freshSearch.SearchMode != "fts5" || freshSearch.Count == 0 {
		t.Fatalf("expected fts5 hits after completed sync, got %+v", freshSearch)
	}
	if freshSearch.SyncStatus.State != "fresh" || freshSearch.SyncStatus.Freshness != "fresh" || freshSearch.SyncStatus.Coverage != "complete" {
		t.Fatalf("expected fresh/fresh/complete for sessions_search after completed sync, got %+v", freshSearch.SyncStatus)
	}
}

func TestBackgroundSyncManagerSnapshotLockContentionAndCompletion(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-as"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", filepath.Join(tmp, "grokbot-app"))
	t.Setenv("LAP_GROKBOT_HOME", filepath.Join(tmp, "grokbot"))
	t.Setenv("LAP_DSH_HOME", filepath.Join(tmp, "dsh"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")

	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	mgr := indexer.NewBackgroundSyncManager(15 * time.Second)

	// 1. Cold state before any sync
	coldSnap := mgr.Snapshot(ctx, st, false, false)
	if coldSnap.State != "unknown" || coldSnap.Freshness != "unknown" || coldSnap.Coverage != "unknown" {
		t.Fatalf("expected unknown/unknown/unknown before sync, got %+v", coldSnap)
	}

	// 2. External sync.lock contention: TriggerOrJoin must NOT pretend sync succeeded
	lock, acquired := indexer.TryAcquireSyncLock(tmp)
	if !acquired {
		t.Fatalf("expected to acquire sync.lock")
	}
	_ = mgr.TriggerOrJoin(ctx, st, indexer.SyncOptions{}, 50*time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for mgr.IsSyncing() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	lockedSnap := mgr.Snapshot(ctx, st, false, false)
	if lockedSnap.State != "syncing_in_background" || !lockedSnap.ExternalSyncLock || lockedSnap.Freshness != "unknown" || lockedSnap.Coverage != "unknown" || lockedSnap.LastSyncedAtMs != 0 {
		lock.Release()
		t.Fatalf("expected honest external lock contention snapshot, got %+v", lockedSnap)
	}
	lock.Release()

	// 3. Normal sync after lock is released
	_ = mgr.TriggerOrJoin(ctx, st, indexer.SyncOptions{}, 2*time.Second)
	deadline = time.Now().Add(5 * time.Second)
	for mgr.IsSyncing() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	freshSnap := mgr.Snapshot(ctx, st, false, false)
	if freshSnap.State != "fresh" || freshSnap.Freshness != "fresh" || freshSnap.Coverage != "complete" {
		t.Fatalf("expected fresh/fresh/complete after sync, got %+v", freshSnap)
	}
	if freshSnap.ExternalSyncLock || freshSnap.LastSyncedAtMs == 0 || freshSnap.CacheAgeSec == nil {
		t.Fatalf("expected lastSyncedAtMs>0, cacheAgeSec!=nil, externalSyncLock=false, got %+v", freshSnap)
	}
	wantDrivers := len(indexer.CanonicalSyncDrivers())
	if len(freshSnap.DriversSynced) != wantDrivers || len(freshSnap.DriversPending) != 0 {
		t.Fatalf("expected %d synced drivers and 0 pending, got synced=%v pending=%v", wantDrivers, freshSnap.DriversSynced, freshSnap.DriversPending)
	}
}

func TestSearchNoSyncDuringBackgroundRefresh(t *testing.T) {
	cs, st, tmp := setupMCPTestClient(t)
	ctx := t.Context()
	seedCodexRolloutFixture(t, filepath.Join(tmp, "codex"), "11112222-3333-4444-5555-666677778888", "coldmissing")
	noSync := searchInput{NoSync: true}
	if !noSync.needsDirectSearch(ctx, st, true, 0) {
		t.Fatal("empty store lost cold search")
	}
	got, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "sessions_search", Arguments: map[string]any{"query": "coldmissing", "format": "json", "noSync": true},
	})
	if err != nil || got.IsError {
		t.Fatalf("cold search: %v %v", got, err)
	}
	var cold struct {
		Count      int                  `json:"count"`
		SyncStatus indexer.SyncSnapshot `json:"syncStatus"`
	}
	if err := json.Unmarshal([]byte(firstText(t, got)), &cold); err != nil {
		t.Fatal(err)
	}
	if cold.Count != 1 || cold.SyncStatus.Coverage != "partial" {
		t.Fatalf("cold result %+v", cold)
	}
	if err := st.InsertTranscriptEvent(ctx, &store.TranscriptEvent{SessionURI: "lap://codex/already-indexed", Seq: 1, Role: "assistant", Kind: "message", TextSnippet: "other"}); err != nil {
		t.Fatal(err)
	}
	lock, acquired := indexer.TryAcquireSyncLock(tmp)
	if !acquired {
		t.Fatal("acquire external refresh lock")
	}
	defer lock.Release()
	got, err = cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "sessions_search", Arguments: map[string]any{"query": "coldmissing", "format": "json", "noSync": true},
	})
	if err != nil || got.IsError {
		t.Fatalf("indexed search: %v %v", got, err)
	}
	var indexed struct {
		Count      int                  `json:"count"`
		SearchMode string               `json:"searchMode"`
		SyncNote   string               `json:"syncNote"`
		SyncStatus indexer.SyncSnapshot `json:"syncStatus"`
	}
	if err := json.Unmarshal([]byte(firstText(t, got)), &indexed); err != nil {
		t.Fatal(err)
	}
	if indexed.Count != 0 || indexed.SearchMode != "fts5" || indexed.SyncStatus.Coverage == "complete" || !strings.Contains(indexed.SyncNote, "only the current index") {
		t.Fatalf("refresh result %+v", indexed)
	}
	for _, n := range []int{0, 1} {
		if noSync.needsDirectSearch(ctx, st, true, n) {
			t.Errorf("noSync with %d hits rescanned disk", n)
		}
		if !(searchInput{}).needsDirectSearch(ctx, st, true, n) {
			t.Errorf("regular live search with %d hits lost fallback", n)
		}
	}
}
