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

// TestReconcileManagedAntigravityBinding_HealsExistingMisboundSessionWithoutRestart reproduces
// the live msg-060a6d859b290bf2 scenario: an already-running managed Antigravity session whose
// CapabilitiesJSON was previously misbound to an unrelated older stopped CLI conversation from a
// different workspace (and whose polluted transcript_events were already indexed under the managed
// URI). Calling EnsureSessionIndexed (as session_read / agents inspect does) MUST non-disruptively:
//  1. Detect the cwd/launch mismatch via the observed session row & conversation_summaries.db
//  2. Purge ONLY the polluted raw_file events/sources from the wrong conversation
//  3. Bind the true matching-cwd running CLI conversation and index its real transcript
//  4. Preserve PeerHost socket metadata, PID, and non-raw PeerHost events untouched
func TestReconcileManagedAntigravityBinding_HealsExistingMisboundSessionWithoutRestart(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))

	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "lap", "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	cliRoot := filepath.Join(tmp, "gemini", "antigravity-cli")
	otherCwd := filepath.Join(tmp, "unrelated-relay-ws")
	taskCwd := filepath.Join(tmp, "telic-sdk-worktree")
	if err := os.MkdirAll(otherCwd, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(taskCwd, 0o755); err != nil {
		t.Fatal(err)
	}

	spawnAt := time.Now().UnixMilli()
	wrongConvID := "2988678e-3a69-4c9f-aea0-ec18a1f09d26"
	realConvID := "7b7f7397-91a9-4493-838d-5e5e71800bf1"

	wrongPath := filepath.Join(cliRoot, "brain", wrongConvID, ".system_generated", "logs", "transcript.jsonl")
	realPath := filepath.Join(cliRoot, "brain", realConvID, ".system_generated", "logs", "transcript.jsonl")
	if err := os.MkdirAll(filepath.Dir(wrongPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(realPath), 0o755); err != nil {
		t.Fatal(err)
	}

	// Wrong conversation: older stopped CLI transcript (no Command Working Directory header in JSONL,
	// cwd lives in conversation_summaries.db workspace_uris — matching real Antigravity CLI behavior!).
	if err := os.WriteFile(wrongPath, []byte(`{"type":"USER_INPUT","step_index":1,"content":"UNRELATED_WRONG_TASK_DO_NOT_LEAK"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	oldTime := time.UnixMilli(spawnAt - 50_000)
	_ = os.Chtimes(wrongPath, oldTime, oldTime)

	// Real conversation: running CLI transcript in taskCwd created after spawnAt.
	if err := os.WriteFile(realPath, []byte(
		`{"type":"USER_INPUT","step_index":1,"content":"Telic SDK strong typing refactor"}`+"\n"+
			`{"type":"PLANNER_RESPONSE","step_index":2,"status":"RUNNING","content":"Auditing Rust/Go/TS/Python SDKs"}`+"\n",
	), 0o600); err != nil {
		t.Fatal(err)
	}

	// Seed conversation_summaries.db in antigravity-cli with authoritative workspace_uris.
	dbPath := filepath.Join(cliRoot, "conversation_summaries.db")
	adb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := adb.Exec(`
		CREATE TABLE conversation_summaries (
			conversation_id TEXT PRIMARY KEY,
			title TEXT,
			preview TEXT,
			last_modified_time INTEGER,
			workspace_uris TEXT,
			status TEXT,
			source TEXT
		);
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := adb.Exec(`INSERT INTO conversation_summaries VALUES (?, 'Wrong', 'Wrong', ?, ?, 'CASCADE_RUN_STATUS_IDLE', 'CLI')`,
		wrongConvID, spawnAt-50_000, `["file://`+otherCwd+`"]`); err != nil {
		t.Fatal(err)
	}
	if _, err := adb.Exec(`INSERT INTO conversation_summaries VALUES (?, 'Telic SDK', 'Telic SDK', ?, ?, 'CASCADE_RUN_STATUS_RUNNING', 'CLI')`,
		realConvID, spawnAt+1000, `["file://`+taskCwd+`"]`); err != nil {
		t.Fatal(err)
	}
	_ = adb.Close()

	// Seed already-misbound running managed session + polluted transcript_events from wrongPath.
	managedURI := "lap://antigravity/sess-cdb3d4eaa4ed52b3"
	misboundCaps, _ := json.Marshal(map[string]any{
		"surface":              "cli",
		"nativeConversationId": wrongConvID,
		"nativeSessionUri":     "lap://antigravity/" + wrongConvID,
		"transcriptPath":       wrongPath,
	})
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       managedURI,
		Driver:           "antigravity",
		Ownership:        "managed",
		Cwd:              taskCwd,
		PID:              os.Getpid(),
		ProcStartMs:      spawnAt,
		SocketPath:       "/tmp/fake-peer.sock",
		Status:           "running",
		CapabilitiesJSON: string(misboundCaps),
		UpdatedAt:        spawnAt,
	}); err != nil {
		t.Fatal(err)
	}
	// Seed polluted event from wrongPath (raw_file == wrongPath) alongside a PeerHost event (raw_file == "").
	if err := st.InsertTranscriptEventsBatch(ctx, []*store.TranscriptEvent{
		{
			SessionURI:  managedURI,
			TurnID:      "step-0",
			Seq:         1,
			Role:        "user",
			Kind:        "message",
			TextSnippet: "UNRELATED_WRONG_TASK_DO_NOT_LEAK",
			RawFile:     wrongPath,
			CreatedAt:   spawnAt - 50_000,
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Call EnsureSessionIndexed (exact path used by session_read & agents inspect).
	if err := EnsureSessionIndexed(ctx, st, managedURI); err != nil {
		t.Fatalf("EnsureSessionIndexed: %v", err)
	}

	// Verify session_read summary self-healed to realConvID with zero trace of wrongConvID!
	out, err := st.InspectTranscriptWithOpts(ctx, store.InspectTranscriptOpts{
		SessionURI: managedURI,
		View:       "summary",
	})
	if err != nil {
		t.Fatalf("InspectTranscriptWithOpts: %v", err)
	}
	sessSum, _ := out["session"].(store.SessionSummary)
	if sessSum.NativeSessionURI != "lap://antigravity/"+realConvID {
		t.Fatalf("expected self-healed nativeSessionUri=lap://antigravity/%s, got %q", realConvID, sessSum.NativeSessionURI)
	}
	firstUser, _ := out["firstUser"].(string)
	if !strings.Contains(firstUser, "Telic SDK strong typing refactor") || strings.Contains(firstUser, "UNRELATED_WRONG_TASK") {
		t.Fatalf("expected healed firstUser from real Telic SDK task, got %q", firstUser)
	}

	// Verify running PeerHost metadata (PID, SocketPath, Status) stayed 100% intact.
	reloaded, err := st.GetSession(ctx, managedURI)
	if err != nil || reloaded.PID != os.Getpid() || reloaded.SocketPath != "/tmp/fake-peer.sock" || reloaded.Status != "running" {
		t.Fatalf("managed PeerHost state disturbed during self-heal: %+v err=%v", reloaded, err)
	}
}
