package indexer

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func createTestAntigravityDB(t *testing.T, dbPath string) *sql.DB {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open test antigravity db: %v", err)
	}
	schema := `
CREATE TABLE conversation_summaries (
	conversation_id TEXT PRIMARY KEY,
	title TEXT NOT NULL DEFAULT "",
	preview TEXT NOT NULL DEFAULT "",
	step_count INTEGER NOT NULL DEFAULT 0,
	last_modified_time DATETIME NOT NULL,
	workspace_uris TEXT NOT NULL,
	status TEXT NOT NULL DEFAULT "",
	source TEXT NOT NULL DEFAULT "",
	project_id TEXT NOT NULL DEFAULT "",
	agent_name TEXT NOT NULL DEFAULT "",
	parent_conversation_id TEXT NOT NULL DEFAULT "",
	not_fully_idle NUMERIC NOT NULL DEFAULT 0,
	killed NUMERIC NOT NULL DEFAULT 0
);
CREATE TABLE conversation_parents (
	conversation_id TEXT PRIMARY KEY,
	parent_id TEXT NOT NULL
);`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		t.Fatalf("create test schema: %v", err)
	}
	return db
}

func TestAntigravityDiscoverySubagentsAndIncrementalTranscript(t *testing.T) {
	_, _, _, _, st := setupIsolatedEnv(t)
	agyBase := t.TempDir()
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyBase)
	ctx := context.Background()

	appRoot := filepath.Join(agyBase, "antigravity")
	cliRoot := filepath.Join(agyBase, "antigravity-cli")

	// Populate app conversation_summaries.db with active parent, stopped subagent (via conversation_parents), and stopped top-level.
	db := createTestAntigravityDB(t, filepath.Join(appRoot, "conversation_summaries.db"))
	_, err := db.Exec(`
INSERT INTO conversation_summaries (conversation_id, title, preview, last_modified_time, workspace_uris, status, source, project_id, agent_name, parent_conversation_id, not_fully_idle, killed)
VALUES
  ('conv-main-1', 'Implement Antigravity', 'Build full driver', '2026-12-05 18:00:00.123456+00:00', '["file:///Users/demo/my%20repo"]', 'CASCADE_RUN_STATUS_RUNNING', 'app', 'proj-1', 'default', '', 1, 0),
  ('conv-sub-1', 'Subagent Task', 'Child work', '2026-12-05 17:55:00+00:00', '["file:///Users/demo/my%20repo"]', 'CASCADE_RUN_STATUS_IDLE', 'app', 'proj-1', 'research', '', 0, 0),
  ('conv-old-1', 'Older Session', 'Old work', '2026-12-01 10:00:00+00:00', 'file:///Users/demo/other', 'CASCADE_RUN_STATUS_IDLE', 'app', 'proj-2', '', '', 0, 0);
INSERT INTO conversation_parents (conversation_id, parent_id) VALUES ('conv-sub-1', 'conv-main-1');
`)
	if err != nil {
		t.Fatalf("seed antigravity db: %v", err)
	}
	_ = db.Close()

	// Create transcript for conv-main-1.
	mainTranscript := filepath.Join(appRoot, "brain", "conv-main-1", ".system_generated", "logs", "transcript.jsonl")
	if err := os.MkdirAll(filepath.Dir(mainTranscript), 0o755); err != nil {
		t.Fatal(err)
	}
	line1 := `{"step_index":0,"type":"USER_INPUT","status":"DONE","created_at":"2026-12-05T18:00:01Z","content":"Add Antigravity support"}` + "\n"
	line2 := `{"step_index":1,"type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-05T18:00:02Z","content":"Inspecting files now","tool_calls":[{"name":"read_file","args":{"Path":"\"/Users/demo/my repo/main.go\""}}]}` + "\n"
	line3 := `{"step_index":2,"type":"GENERIC","status":"DONE","created_at":"2026-12-05T18:00:03Z","content":"package main"}` + "\n"
	if err := os.WriteFile(mainTranscript, []byte(line1+line2+line3), 0o644); err != nil {
		t.Fatal(err)
	}

	// Create fallback-only CLI session (not in any DB).
	cliTranscript := filepath.Join(cliRoot, "brain", "conv-cli-fallback", ".system_generated", "logs", "transcript.jsonl")
	if err := os.MkdirAll(filepath.Dir(cliTranscript), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cliTranscript, []byte(`{"step_index":0,"type":"USER_INPUT","status":"DONE","created_at":"2026-12-04T12:00:00Z","content":"CLI fallback prompt"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Make cliTranscript older than mainTranscript so MaxFilesPerDriver=1 tests lazy indexing too.
	oldTime := time.Now().Add(-2 * time.Hour)
	_ = os.Chtimes(cliTranscript, oldTime, oldTime)

	// Run SyncAll with MaxFilesPerDriver=1 so only mainTranscript is eagerly indexed.
	rep1, err := SyncAll(ctx, st, SyncOptions{MaxFilesPerDriver: 1})
	if err != nil {
		t.Fatalf("SyncAll failed: %v", err)
	}
	if len(rep1.Warnings) > 0 {
		t.Fatalf("unexpected warnings: %v", rep1.Warnings)
	}
	// Expect 4 events from mainTranscript: USER_INPUT + PLANNER_RESPONSE content + tool_call + GENERIC tool_result.
	if rep1.EventsIndexed != 4 {
		t.Fatalf("expected 4 events indexed, got %d", rep1.EventsIndexed)
	}

	// Verify active parent session metadata.
	mainSess, err := st.GetSession(ctx, "lap://antigravity/conv-main-1")
	if err != nil {
		t.Fatalf("get main session: %v", err)
	}
	if mainSess.Status != "running" || mainSess.Ownership != "observed" {
		t.Fatalf("expected running/observed for Antigravity App GUI session, got %s/%s", mainSess.Status, mainSess.Ownership)
	}
	if mainSess.Cwd != "/Users/demo/my repo" {
		t.Fatalf("expected unescaped cwd '/Users/demo/my repo', got %q", mainSess.Cwd)
	}

	// Verify subagent filtering: default ls --all hides conv-sub-1, --include-subagents shows it.
	topLevel, _, _, err := st.ListSessionsFiltered(ctx, store.SessionFilter{
		IncludeAll:       true,
		IncludeSubagents: false,
		Driver:           "antigravity",
	})
	if err != nil {
		t.Fatalf("list top-level: %v", err)
	}
	for _, s := range topLevel {
		if s.SessionURI == "lap://antigravity/conv-sub-1" {
			t.Fatalf("subagent conv-sub-1 should be hidden by default")
		}
	}
	if len(topLevel) != 3 { // conv-main-1, conv-old-1, conv-cli-fallback
		t.Fatalf("expected 3 top-level antigravity sessions, got %d", len(topLevel))
	}

	withSub, _, _, err := st.ListSessionsFiltered(ctx, store.SessionFilter{
		IncludeAll:       true,
		IncludeSubagents: true,
		Driver:           "antigravity",
	})
	if err != nil {
		t.Fatalf("list with subagents: %v", err)
	}
	if len(withSub) != 4 {
		t.Fatalf("expected 4 antigravity sessions with subagents, got %d", len(withSub))
	}

	// Verify parentUri in subagent CapabilitiesJSON.
	subSess, err := st.GetSession(ctx, "lap://antigravity/conv-sub-1")
	if err != nil {
		t.Fatalf("get subagent session: %v", err)
	}
	var subCaps map[string]any
	if err := json.Unmarshal([]byte(subSess.CapabilitiesJSON), &subCaps); err != nil {
		t.Fatalf("unmarshal subagent caps: %v", err)
	}
	if subCaps["parentUri"] != "lap://antigravity/conv-main-1" {
		t.Fatalf("expected parentUri lap://antigravity/conv-main-1, got %v", subCaps["parentUri"])
	}

	// Verify parsed events & files_touched on mainTranscript.
	evs, err := st.ListTranscriptEvents(ctx, "lap://antigravity/conv-main-1")
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(evs) != 4 {
		t.Fatalf("expected 4 events, got %d", len(evs))
	}
	if evs[0].Role != "user" || evs[0].Kind != "message" {
		t.Fatalf("unexpected event[0]: %+v", evs[0])
	}
	if evs[1].Role != "assistant" || evs[1].Kind != "message" {
		t.Fatalf("unexpected event[1]: %+v", evs[1])
	}
	if evs[2].Role != "assistant" || evs[2].Kind != "tool_call" || evs[2].ToolName != "read_file" {
		t.Fatalf("unexpected event[2]: %+v", evs[2])
	}
	if !strings.Contains(evs[2].FilesTouched, "/Users/demo/my repo/main.go") {
		t.Fatalf("expected unquoted file path in FilesTouched, got %q", evs[2].FilesTouched)
	}
	if evs[3].Role != "tool" || evs[3].Kind != "tool_result" {
		t.Fatalf("unexpected event[3]: %+v", evs[3])
	}

	// Append an ERROR GENERIC event and re-sync: only 1 new event should be indexed.
	errLine := `{"step_index":3,"type":"GENERIC","status":"ERROR","created_at":"2026-12-05T18:00:04Z","content":"command exited with code 1"}` + "\n"
	f, err := os.OpenFile(mainTranscript, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(errLine)
	_ = f.Close()

	rep2, err := SyncAll(ctx, st, SyncOptions{MaxFilesPerDriver: 1})
	if err != nil {
		t.Fatalf("second SyncAll failed: %v", err)
	}
	if rep2.EventsIndexed != 1 {
		t.Fatalf("expected 1 incremental event after append, got %d", rep2.EventsIndexed)
	}
	evs2, _ := st.ListTranscriptEvents(ctx, "lap://antigravity/conv-main-1")
	if len(evs2) != 5 || evs2[4].Kind != "error" {
		t.Fatalf("expected 5th event with kind=error, got len=%d last=%+v", len(evs2), evs2[len(evs2)-1])
	}

	// Verify lazy EnsureSessionIndexed indexes the skipped CLI fallback session on demand.
	cliEvsBefore, _ := st.ListTranscriptEvents(ctx, "lap://antigravity/conv-cli-fallback")
	if len(cliEvsBefore) != 0 {
		t.Fatalf("expected 0 events before lazy index, got %d", len(cliEvsBefore))
	}
	if err := EnsureSessionIndexed(ctx, st, "lap://antigravity/conv-cli-fallback"); err != nil {
		t.Fatalf("EnsureSessionIndexed failed: %v", err)
	}
	cliEvsAfter, _ := st.ListTranscriptEvents(ctx, "lap://antigravity/conv-cli-fallback")
	if len(cliEvsAfter) != 1 || cliEvsAfter[0].TextSnippet != "CLI fallback prompt" {
		t.Fatalf("expected 1 lazily indexed event, got %+v", cliEvsAfter)
	}
}
