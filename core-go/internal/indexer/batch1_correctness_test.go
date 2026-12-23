package indexer

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func writeTestJSONL(t *testing.T, path string, lines []map[string]any) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	for _, rec := range lines {
		b, err := json.Marshal(rec)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if _, err := f.Write(append(b, '\n')); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
}

func appendTestJSONL(t *testing.T, path string, lines []map[string]any) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open append %s: %v", path, err)
	}
	defer f.Close()
	for _, rec := range lines {
		b, err := json.Marshal(rec)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if _, err := f.Write(append(b, '\n')); err != nil {
			t.Fatalf("write append: %v", err)
		}
	}
}

func seedAntigravitySummariesDB(t *testing.T, dbPath string, rows []struct {
	convID string
	title  string
	modMs  int64
}) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		t.Fatalf("mkdir db dir: %v", err)
	}
	db, err := sql.Open("sqlite", "file:"+dbPath)
	if err != nil {
		t.Fatalf("open antigravity summaries db: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE conversation_summaries (
		conversation_id TEXT PRIMARY KEY,
		title TEXT,
		preview TEXT,
		last_modified_time INTEGER,
		status TEXT,
		source TEXT
	)`); err != nil {
		t.Fatalf("create conversation_summaries: %v", err)
	}
	for _, r := range rows {
		if _, err := db.Exec(
			`INSERT INTO conversation_summaries(conversation_id, title, preview, last_modified_time, status, source) VALUES (?, ?, '', ?, 'IDLE', 'APP')`,
			r.convID, r.title, r.modMs,
		); err != nil {
			t.Fatalf("insert summary %s: %v", r.convID, err)
		}
	}
}

func TestAntigravity14DayRetentionUnitBoundaryFullScanAndExplicitRead(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	agyRoot := filepath.Join(tmp, "gemini")
	lapHome := filepath.Join(tmp, "lap")
	t.Setenv("HOME", tmp)
	t.Setenv("LAP_HOME", lapHome)
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyRoot)
	t.Setenv("LAP_TRANSCRIPT_RETENTION_DAYS", "")
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "empty-codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "empty-claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "empty-claude-as"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "empty-gemini"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "empty-opencode"))

	now := time.Now()
	within14d := now.Add(-(14*24*time.Hour - time.Hour)) // 13d23h ago (strictly inside 14d)
	beyond14d := now.Add(-(14*24*time.Hour + time.Hour)) // 14d01h ago (strictly outside 14d)

	// Path 1: brain/ directory walk discovery (antigravity-cli root).
	brainInID := "agy-brain-13d23h"
	brainOutID := "agy-brain-14d01h"
	brainInPath := filepath.Join(agyRoot, "antigravity-cli", "brain", brainInID, ".system_generated", "logs", "transcript.jsonl")
	brainOutPath := filepath.Join(agyRoot, "antigravity-cli", "brain", brainOutID, ".system_generated", "logs", "transcript.jsonl")

	// Path 2: conversation_summaries.db SQLite discovery (antigravity app root).
	sqliteInID := "agy-sqlite-13d23h"
	sqliteOutID := "agy-sqlite-14d01h"
	sqliteInPath := filepath.Join(agyRoot, "antigravity", "brain", sqliteInID, ".system_generated", "logs", "transcript.jsonl")
	sqliteOutPath := filepath.Join(agyRoot, "antigravity", "brain", sqliteOutID, ".system_generated", "logs", "transcript.jsonl")

	for _, f := range []struct {
		path    string
		ts      time.Time
		content string
	}{
		{brainInPath, within14d, "BrainWithin14dMarker"},
		{brainOutPath, beyond14d, "BrainBeyond14dMarker"},
		{sqliteInPath, within14d, "SQLiteWithin14dMarker"},
		{sqliteOutPath, beyond14d, "SQLiteBeyond14dMarker"},
	} {
		writeTestJSONL(t, f.path, []map[string]any{
			{"type": "USER_INPUT", "created_at": f.ts.UTC().Format(time.RFC3339), "content": f.content},
		})
		if err := os.Chtimes(f.path, f.ts, f.ts); err != nil {
			t.Fatalf("chtimes %s: %v", f.path, err)
		}
	}
	seedAntigravitySummariesDB(t, filepath.Join(agyRoot, "antigravity", "conversation_summaries.db"), []struct {
		convID string
		title  string
		modMs  int64
	}{
		{sqliteInID, "SQLite Within 14d", within14d.UnixMilli()},
		{sqliteOutID, "SQLite Beyond 14d", beyond14d.UnixMilli()},
	})

	// 1. Default SyncAll (FullScan=false): indexes both 13d23h sessions, skips both 14d01h transcripts.
	db1 := filepath.Join(lapHome, "state1.db")
	st1, err := store.Open(ctx, db1)
	if err != nil {
		t.Fatalf("open db1: %v", err)
	}
	defer st1.Close()

	if _, err := SyncAll(ctx, st1, SyncOptions{IncludeCloud: false}); err != nil {
		t.Fatalf("SyncAll default: %v", err)
	}

	for _, id := range []string{brainInID, sqliteInID} {
		evs, err := st1.ListTranscriptEvents(ctx, "lap://antigravity/"+id)
		if err != nil || len(evs) != 1 {
			t.Fatalf("expected 1 event for 13d23h session %s, err=%v len=%d", id, err, len(evs))
		}
	}
	for _, id := range []string{brainOutID, sqliteOutID} {
		evs, err := st1.ListTranscriptEvents(ctx, "lap://antigravity/"+id)
		if err != nil || len(evs) != 0 {
			t.Fatalf("expected 0 events for 14d01h session %s on default SyncAll, err=%v len=%d", id, err, len(evs))
		}
		if sess, gErr := st1.GetSession(ctx, "lap://antigravity/"+id); gErr != nil || sess == nil {
			t.Fatalf("expected session metadata for 14d01h session %s, err=%v", id, gErr)
		}
	}

	// 2. Explicit EnsureSessionIndexed on >14d sessions (both brain and sqlite) indexes on demand.
	for _, tc := range []struct {
		id      string
		content string
	}{
		{brainOutID, "BrainBeyond14dMarker"},
		{sqliteOutID, "SQLiteBeyond14dMarker"},
	} {
		if err := EnsureSessionIndexed(ctx, st1, "lap://antigravity/"+tc.id); err != nil {
			t.Fatalf("EnsureSessionIndexed %s: %v", tc.id, err)
		}
		evs, err := st1.ListTranscriptEvents(ctx, "lap://antigravity/"+tc.id)
		if err != nil || len(evs) != 1 || evs[0].TextSnippet != tc.content {
			t.Fatalf("expected explicit >14d indexing for %s to succeed, err=%v evs=%+v", tc.id, err, evs)
		}
	}

	// 3. FullScan=true on a fresh DB indexes all 4 sessions regardless of 14d boundary.
	db2 := filepath.Join(lapHome, "state2.db")
	st2, err := store.Open(ctx, db2)
	if err != nil {
		t.Fatalf("open db2: %v", err)
	}
	defer st2.Close()

	if _, err := SyncAll(ctx, st2, SyncOptions{IncludeCloud: false, FullScan: true}); err != nil {
		t.Fatalf("SyncAll FullScan: %v", err)
	}
	for _, id := range []string{brainInID, brainOutID, sqliteInID, sqliteOutID} {
		evs, err := st2.ListTranscriptEvents(ctx, "lap://antigravity/"+id)
		if err != nil || len(evs) != 1 {
			t.Fatalf("expected FullScan to index %s, err=%v len=%d", id, err, len(evs))
		}
	}
}

func TestParseDiskLineEventsMatchesIndexersAcrossProviders(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "lap", "state.db")
	t.Setenv("HOME", tmp)
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("CODEX_HOME", filepath.Join(tmp, ".codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, ".claude"))
	t.Setenv("CLAUDE_CONFIG_DIR", "")
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "empty-claude-as"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, ".gemini"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, ".gemini"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_GROKBOT_HOME", filepath.Join(tmp, "grok"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", filepath.Join(tmp, "grok-as"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("LAP_TRANSCRIPT_RETENTION_DAYS", "")

	longBody := strings.Repeat("consistent-body-payload-", 220) // > 4096 bytes to verify truncation alignment

	// 1. Antigravity fixture with step_index -> step-3 TurnID, multi tool_calls, and GENERIC error.
	agyID := "agy-parity-001"
	agyURI := "lap://antigravity/" + agyID
	agyPath := filepath.Join(tmp, ".gemini", "antigravity-cli", "brain", agyID, ".system_generated", "logs", "transcript.jsonl")
	writeTestJSONL(t, agyPath, []map[string]any{
		{"type": "USER_INPUT", "step_index": 3, "created_at": "2026-12-22T10:00:01Z", "content": "Check step-3 parity"},
		{
			"type": "PLANNER_RESPONSE", "step_index": 4, "created_at": "2026-12-22T10:00:02Z",
			"content": longBody,
			"tool_calls": []any{
				map[string]any{"name": "edit_file", "args": map[string]any{"Path": "/repo/a.go", "Replacement": "x"}},
				map[string]any{"name": "run_command", "args": map[string]any{"CommandLine": "go test ./..."}},
			},
		},
		{"type": "GENERIC", "turn_id": "gen-turn-9", "status": "ERROR", "created_at": "2026-12-22T10:00:03Z", "content": "compile failed"},
	})

	// 2. Codex fixture with session_meta, response_item message/function_call/function_call_output, and event_msg.
	codexID := "c0de9999-1111-2222-3333-444444444444"
	codexURI := "lap://codex/" + codexID
	codexPath := filepath.Join(tmp, ".codex", "sessions", "2026", "12", "22", "rollout-2026-12-22T10-00-00-"+codexID+".jsonl")
	writeTestJSONL(t, codexPath, []map[string]any{
		{"timestamp": "2026-12-22T10:00:00Z", "type": "session_meta", "payload": map[string]any{"id": codexID, "cwd": "/tmp/codex-parity"}},
		{"timestamp": "2026-12-22T10:00:01Z", "type": "response_item", "payload": map[string]any{"id": "msg-1", "type": "message", "role": "user", "content": []any{map[string]any{"type": "input_text", "text": longBody}}}},
		{"timestamp": "2026-12-22T10:00:02Z", "type": "response_item", "payload": map[string]any{"call_id": "call-7", "type": "function_call", "name": "exec_command", "arguments": `{"cmd":"ls","path":"/repo/b.go"}`}},
		{"timestamp": "2026-12-22T10:00:03Z", "type": "response_item", "payload": map[string]any{"call_id": "call-7", "type": "function_call_output", "output": "ok"}},
		{"timestamp": "2026-12-22T10:00:04Z", "type": "event_msg", "payload": map[string]any{"turn_id": "evt-5", "type": "agent_message", "text": "done"}},
	})

	// 3. Claude fixture testing exact TurnID precedence: turn_id, requestId-only (must stay empty!), uuid, and multi-block content.
	claudeID := "c1a0de11-1111-2222-3333-444444444444"
	claudeURI := "lap://claude-code/" + claudeID
	claudePath := filepath.Join(tmp, ".claude", "projects", "-tmp-claude-parity", claudeID+".jsonl")
	writeTestJSONL(t, claudePath, []map[string]any{
		{"type": "user", "turn_id": "t1", "sessionId": claudeID, "cwd": "/tmp/claude-parity", "timestamp": "2026-12-22T10:00:01Z", "message": map[string]any{"role": "user", "content": "Check turn_id priority"}},
		{"type": "user", "requestId": "r1", "sessionId": claudeID, "cwd": "/tmp/claude-parity", "timestamp": "2026-12-22T10:00:02Z", "message": map[string]any{"role": "user", "content": "RequestId-only line must have empty turn_id"}},
		{
			"type": "assistant", "uuid": "u-42", "sessionId": claudeID, "cwd": "/tmp/claude-parity", "timestamp": "2026-12-22T10:00:03Z",
			"message": map[string]any{
				"role": "assistant",
				"content": []any{
					map[string]any{"type": "text", "text": longBody},
					map[string]any{"type": "tool_use", "name": "Edit", "input": map[string]any{"file_path": "/repo/c.go", "new_string": "y"}},
				},
			},
		},
	})

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	if _, err := SyncAll(ctx, st, SyncOptions{IncludeCloud: false}); err != nil {
		t.Fatalf("SyncAll: %v", err)
	}

	checkDriverParity := func(provider, uri, filePath string) {
		t.Helper()
		indexed, err := st.ListTranscriptEvents(ctx, uri)
		if err != nil || len(indexed) == 0 {
			t.Fatalf("%s: expected indexed events, err=%v len=%d", provider, err, len(indexed))
		}

		// Parse raw JSONL line-by-line via ParseDiskLineEvents.
		f, err := os.Open(filePath)
		if err != nil {
			t.Fatalf("%s: open file: %v", provider, err)
		}
		defer f.Close()
		var parsed []ParsedDiskEvent
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		for sc.Scan() {
			lineEvs, pErr := ParseDiskLineEvents(provider, sc.Bytes())
			if pErr != nil {
				t.Fatalf("%s: ParseDiskLineEvents error: %v", provider, pErr)
			}
			parsed = append(parsed, lineEvs...)
		}
		if err := sc.Err(); err != nil {
			t.Fatalf("%s: scanner error: %v", provider, err)
		}
		if len(parsed) != len(indexed) {
			t.Fatalf("%s: event count mismatch: parsed=%d indexed=%d", provider, len(parsed), len(indexed))
		}
		sawUntruncatedLongBody := false
		for i := range indexed {
			p := parsed[i]
			ix := indexed[i]
			if p.TurnID != ix.TurnID || p.Role != ix.Role || p.Kind != ix.Kind || p.ToolName != ix.ToolName {
				t.Fatalf("%s[%d]: metadata mismatch:\n  parsed =%+v\n  indexed=%+v", provider, i, p, ix)
			}
			if marshalFilesTouched(p.FilesTouched) != ix.FilesTouched {
				t.Fatalf("%s[%d]: files mismatch: parsed=%q indexed=%q", provider, i, marshalFilesTouched(p.FilesTouched), ix.FilesTouched)
			}
			if TruncateSnippet(p.Text, maxSnippetBytes) != ix.TextSnippet {
				t.Fatalf("%s[%d]: truncated text mismatch: len(parsed)=%d len(indexed)=%d", provider, i, len(TruncateSnippet(p.Text, maxSnippetBytes)), len(ix.TextSnippet))
			}
			if p.Text == longBody && len(p.Text) > maxSnippetBytes && len(ix.TextSnippet) == maxSnippetBytes {
				sawUntruncatedLongBody = true
			}
		}
		if !sawUntruncatedLongBody {
			t.Fatalf("%s: expected ParseDiskLineEvents to preserve full untruncated longBody (>%d bytes)", provider, maxSnippetBytes)
		}

		// Verify disk fallback LoadTranscriptEventsFromDisk also matches DB indexed rows.
		sess, err := st.GetSession(ctx, uri)
		if err != nil || sess == nil {
			t.Fatalf("%s: get session: %v", provider, err)
		}
		diskEvs, err := LoadTranscriptEventsFromDisk(ctx, st, sess)
		if err != nil {
			t.Fatalf("%s: LoadTranscriptEventsFromDisk: %v", provider, err)
		}
		if len(diskEvs) != len(indexed) {
			t.Fatalf("%s: disk_read count=%d != indexed=%d", provider, len(diskEvs), len(indexed))
		}
		for i := range indexed {
			if diskEvs[i].Seq != indexed[i].Seq || diskEvs[i].TurnID != indexed[i].TurnID ||
				diskEvs[i].Role != indexed[i].Role || diskEvs[i].Kind != indexed[i].Kind ||
				diskEvs[i].ToolName != indexed[i].ToolName || diskEvs[i].TextSnippet != indexed[i].TextSnippet {
				t.Fatalf("%s[%d]: disk_read mismatch:\n  disk   =%+v\n  indexed=%+v", provider, i, diskEvs[i], indexed[i])
			}
		}
	}

	checkDriverParity("antigravity", agyURI, agyPath)
	checkDriverParity("codex", codexURI, codexPath)
	checkDriverParity("claude-code", claudeURI, claudePath)

	// Explicitly assert the P1-1 TurnID regression cases.
	agyEvs, _ := st.ListTranscriptEvents(ctx, agyURI)
	if agyEvs[0].TurnID != "step-3" {
		t.Fatalf("expected antigravity step_index:3 -> step-3, got %q", agyEvs[0].TurnID)
	}
	claudeEvs, _ := st.ListTranscriptEvents(ctx, claudeURI)
	if claudeEvs[0].TurnID != "t1" || claudeEvs[1].TurnID != "" || claudeEvs[2].TurnID != "u-42" {
		t.Fatalf("unexpected claude TurnIDs: [%q, %q, %q]", claudeEvs[0].TurnID, claudeEvs[1].TurnID, claudeEvs[2].TurnID)
	}
}

func TestCodexSessionUpsertFailureDoesNotAdvanceCursorAndRecoversOnRetry(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "lap", "state.db")
	t.Setenv("HOME", tmp)
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("CODEX_HOME", filepath.Join(tmp, ".codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, ".claude"))
	t.Setenv("CLAUDE_CONFIG_DIR", "")
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "empty-claude-as"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, ".gemini"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, ".gemini"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_GROKBOT_HOME", filepath.Join(tmp, "grok"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", filepath.Join(tmp, "grok-as"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("LAP_TRANSCRIPT_RETENTION_DAYS", "")

	codexID := "c0de2222-3333-4444-5555-666666666666"
	codexURI := "lap://codex/" + codexID
	codexPath := filepath.Join(tmp, ".codex", "sessions", "2026", "12", "22", "rollout-2026-12-22T10-00-00-"+codexID+".jsonl")
	writeTestJSONL(t, codexPath, []map[string]any{
		{"timestamp": "2026-12-22T10:00:00Z", "type": "session_meta", "payload": map[string]any{"id": codexID, "cwd": "/repo/initial"}},
		{"timestamp": "2026-12-22T10:00:01Z", "type": "response_item", "payload": map[string]any{"type": "message", "role": "user", "content": []any{map[string]any{"type": "input_text", "text": "InitialEvent"}}}},
	})

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	if _, err := SyncAll(ctx, st, SyncOptions{IncludeCloud: false}); err != nil {
		t.Fatalf("initial SyncAll: %v", err)
	}
	srcBefore, err := st.GetTranscriptSource(ctx, "codex:jsonl:"+codexPath)
	if err != nil || srcBefore == nil {
		t.Fatalf("missing codex source: %v", err)
	}

	// Append updated session_meta (new cwd & git branch) plus a new event.
	appendTestJSONL(t, codexPath, []map[string]any{
		{"timestamp": "2026-12-22T10:01:00Z", "type": "session_meta", "payload": map[string]any{"id": codexID, "cwd": "/repo/updated-cwd", "git": map[string]any{"branch": "feat/recovered"}}},
		{"timestamp": "2026-12-22T10:01:01Z", "type": "response_item", "payload": map[string]any{"type": "message", "role": "assistant", "content": []any{map[string]any{"type": "output_text", "text": "RecoveredAfterSessionUpsertFail"}}}},
	})

	// Inject failure on sessions UPDATE/INSERT so upsertSessionPreserving fails.
	rawDB, err := sql.Open("sqlite", "file:"+dbPath)
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	if _, err := rawDB.Exec(`CREATE TRIGGER abort_sessions_update BEFORE UPDATE ON sessions BEGIN SELECT RAISE(ABORT, 'injected_session_fail'); END;`); err != nil {
		t.Fatalf("create sessions trigger: %v", err)
	}

	// EnsureSessionIndexed MUST fail AND must NOT advance cursor_token or commit the new event.
	if err := EnsureSessionIndexed(ctx, st, codexURI); err == nil {
		t.Fatalf("expected EnsureSessionIndexed to fail when sessions upsert fails")
	}
	srcDuringFail, _ := st.GetTranscriptSource(ctx, "codex:jsonl:"+codexPath)
	if srcDuringFail.CursorToken != srcBefore.CursorToken {
		t.Fatalf("codex cursor advanced despite session upsert failure: before=%s after=%s", srcBefore.CursorToken, srcDuringFail.CursorToken)
	}
	evsDuringFail, _ := st.ListTranscriptEvents(ctx, codexURI)
	if len(evsDuringFail) != 1 {
		t.Fatalf("expected 1 event before retry, got %d", len(evsDuringFail))
	}

	// Clear the fault and retry -> BOTH updated session metadata and appended event MUST recover.
	if _, err := rawDB.Exec(`DROP TRIGGER abort_sessions_update;`); err != nil {
		t.Fatalf("drop sessions trigger: %v", err)
	}
	_ = rawDB.Close()

	if err := EnsureSessionIndexed(ctx, st, codexURI); err != nil {
		t.Fatalf("retry EnsureSessionIndexed failed: %v", err)
	}
	sessAfter, err := st.GetSession(ctx, codexURI)
	if err != nil || sessAfter == nil {
		t.Fatalf("get session after retry: %v", err)
	}
	if sessAfter.Cwd != "/repo/updated-cwd" || sessAfter.GitBranch != "feat/recovered" {
		t.Fatalf("expected recovered session metadata (cwd=/repo/updated-cwd, branch=feat/recovered), got cwd=%q branch=%q", sessAfter.Cwd, sessAfter.GitBranch)
	}
	evsAfter, err := st.ListTranscriptEvents(ctx, codexURI)
	if err != nil || len(evsAfter) != 2 || evsAfter[1].TextSnippet != "RecoveredAfterSessionUpsertFail" {
		t.Fatalf("expected recovered event after retry, err=%v evs=%+v", err, evsAfter)
	}
}

func TestCodexAndAntigravityCommitTranscriptDeltaRollbackAndRetry(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "lap", "state.db")
	t.Setenv("HOME", tmp)
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("CODEX_HOME", filepath.Join(tmp, ".codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, ".claude"))
	t.Setenv("CLAUDE_CONFIG_DIR", "")
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "empty-claude-as"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, ".gemini"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, ".gemini"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_GROKBOT_HOME", filepath.Join(tmp, "grok"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", filepath.Join(tmp, "grok-as"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("LAP_TRANSCRIPT_RETENTION_DAYS", "")

	codexID := "c0de1111-2222-3333-4444-555555555555"
	codexPath := filepath.Join(tmp, ".codex", "sessions", "2026", "12", "22", "rollout-2026-12-22T10-00-00-"+codexID+".jsonl")
	codexURI := "lap://codex/" + codexID
	writeTestJSONL(t, codexPath, []map[string]any{
		{"timestamp": "2026-12-22T10:00:00Z", "type": "session_meta", "payload": map[string]any{"id": codexID, "cwd": "/tmp/r"}},
		{"timestamp": "2026-12-22T10:00:01Z", "type": "response_item", "payload": map[string]any{"type": "message", "role": "user", "content": []any{map[string]any{"type": "input_text", "text": "CodexInitialToken"}}}},
	})

	agyID := "agy-atomic-001"
	agyPath := filepath.Join(tmp, ".gemini", "antigravity-cli", "brain", agyID, ".system_generated", "logs", "transcript.jsonl")
	agyURI := "lap://antigravity/" + agyID
	writeTestJSONL(t, agyPath, []map[string]any{
		{"type": "USER_INPUT", "created_at": "2026-12-22T10:00:01Z", "content": "AgyInitialToken"},
	})

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	// Initial clean sync.
	if _, err := SyncAll(ctx, st, SyncOptions{IncludeCloud: false}); err != nil {
		t.Fatalf("initial SyncAll: %v", err)
	}
	codexSrcBefore, err := st.GetTranscriptSource(ctx, "codex:jsonl:"+codexPath)
	if err != nil || codexSrcBefore == nil {
		t.Fatalf("missing codex source: %v", err)
	}
	agySrcBefore, err := st.GetTranscriptSource(ctx, "antigravity:jsonl:"+agyPath)
	if err != nil || agySrcBefore == nil {
		t.Fatalf("missing agy source: %v", err)
	}

	// Append one new event to each file.
	appendTestJSONL(t, codexPath, []map[string]any{
		{"timestamp": "2026-12-22T10:01:00Z", "type": "response_item", "payload": map[string]any{"type": "message", "role": "assistant", "content": []any{map[string]any{"type": "output_text", "text": "CodexAppendedAfterFail"}}}},
	})
	appendTestJSONL(t, agyPath, []map[string]any{
		{"type": "PLANNER_RESPONSE", "created_at": "2026-12-22T10:01:00Z", "content": "AgyAppendedAfterFail"},
	})

	// Inject a write failure on transcript_sources UPDATE (which runs AFTER transcript_events INSERT inside
	// CommitTranscriptDelta) to prove already-inserted transcript_events truly roll back with cursor_token.
	rawDB, err := sql.Open("sqlite", "file:"+dbPath+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	defer rawDB.Close()
	if _, err := rawDB.Exec(`CREATE TRIGGER abort_sources_update BEFORE UPDATE ON transcript_sources BEGIN SELECT RAISE(ABORT, 'injected_source_update_fail'); END;`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}

	// Both EnsureSessionIndexed calls MUST propagate failure, roll back transcript_events, and NOT advance cursor_token.
	if err := EnsureSessionIndexed(ctx, st, codexURI); err == nil {
		t.Fatalf("expected Codex EnsureSessionIndexed to fail under write abort")
	}
	if err := EnsureSessionIndexed(ctx, st, agyURI); err == nil {
		t.Fatalf("expected Antigravity EnsureSessionIndexed to fail under write abort")
	}

	if evs, _ := st.ListTranscriptEvents(ctx, codexURI); len(evs) != 1 {
		t.Fatalf("codex transcript_events were not rolled back on cursor update failure: got %d", len(evs))
	}
	if evs, _ := st.ListTranscriptEvents(ctx, agyURI); len(evs) != 1 {
		t.Fatalf("antigravity transcript_events were not rolled back on cursor update failure: got %d", len(evs))
	}
	codexSrcFailed, _ := st.GetTranscriptSource(ctx, "codex:jsonl:"+codexPath)
	agySrcFailed, _ := st.GetTranscriptSource(ctx, "antigravity:jsonl:"+agyPath)
	if codexSrcFailed.CursorToken != codexSrcBefore.CursorToken {
		t.Fatalf("codex cursor advanced despite write failure: before=%s after=%s", codexSrcBefore.CursorToken, codexSrcFailed.CursorToken)
	}
	if agySrcFailed.CursorToken != agySrcBefore.CursorToken {
		t.Fatalf("antigravity cursor advanced despite write failure: before=%s after=%s", agySrcBefore.CursorToken, agySrcFailed.CursorToken)
	}

	// Remove the trigger and retry -> both appended events must be indexed cleanly with zero loss/duplicates.
	if _, err := rawDB.Exec(`DROP TRIGGER abort_sources_update;`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}

	if err := EnsureSessionIndexed(ctx, st, codexURI); err != nil {
		t.Fatalf("codex retry EnsureSessionIndexed failed: %v", err)
	}
	if err := EnsureSessionIndexed(ctx, st, agyURI); err != nil {
		t.Fatalf("antigravity retry EnsureSessionIndexed failed: %v", err)
	}

	codexEvs, err := st.ListTranscriptEvents(ctx, codexURI)
	if err != nil || len(codexEvs) != 2 || codexEvs[1].TextSnippet != "CodexAppendedAfterFail" {
		t.Fatalf("codex events after retry mismatch: err=%v evs=%+v", err, codexEvs)
	}
	agyEvs, err := st.ListTranscriptEvents(ctx, agyURI)
	if err != nil || len(agyEvs) != 2 || agyEvs[1].TextSnippet != "AgyAppendedAfterFail" {
		t.Fatalf("antigravity events after retry mismatch: err=%v evs=%+v", err, agyEvs)
	}
}

func TestCodexAndAntigravityConcurrentCommitTranscriptDeltaNoDuplicates(t *testing.T) {
	cases := []struct {
		name      string
		driver    string
		setupFunc func(t *testing.T, tmp string) (uri, filePath, sourceID string)
		wantTexts []string
	}{
		{
			name:   "codex",
			driver: "codex",
			setupFunc: func(t *testing.T, tmp string) (string, string, string) {
				id := "c0de7777-8888-9999-aaaa-bbbbbbbbbbbb"
				p := filepath.Join(tmp, ".codex", "sessions", "2026", "12", "22", "rollout-2026-12-22T10-00-00-"+id+".jsonl")
				writeTestJSONL(t, p, []map[string]any{
					{"timestamp": "2026-12-22T10:00:00Z", "type": "session_meta", "payload": map[string]any{"id": id, "cwd": "/tmp/conc"}},
					{"timestamp": "2026-12-22T10:00:01Z", "type": "response_item", "payload": map[string]any{"type": "message", "role": "user", "content": []any{map[string]any{"type": "input_text", "text": "ConcCodex1"}}}},
					{"timestamp": "2026-12-22T10:00:02Z", "type": "response_item", "payload": map[string]any{"type": "message", "role": "assistant", "content": []any{map[string]any{"type": "output_text", "text": "ConcCodex2"}}}},
					{"timestamp": "2026-12-22T10:00:03Z", "type": "response_item", "payload": map[string]any{"type": "message", "role": "user", "content": []any{map[string]any{"type": "input_text", "text": "ConcCodex3"}}}},
				})
				return "lap://codex/" + id, p, "codex:jsonl:" + p
			},
			wantTexts: []string{"ConcCodex1", "ConcCodex2", "ConcCodex3"},
		},
		{
			name:   "antigravity",
			driver: "antigravity",
			setupFunc: func(t *testing.T, tmp string) (string, string, string) {
				id := "agy-conc-001"
				p := filepath.Join(tmp, ".gemini", "antigravity-cli", "brain", id, ".system_generated", "logs", "transcript.jsonl")
				writeTestJSONL(t, p, []map[string]any{
					{"type": "USER_INPUT", "created_at": "2026-12-22T10:00:01Z", "content": "ConcAgy1"},
					{"type": "PLANNER_RESPONSE", "created_at": "2026-12-22T10:00:02Z", "content": "ConcAgy2"},
					{"type": "GENERIC", "status": "OK", "created_at": "2026-12-22T10:00:03Z", "content": "ConcAgy3"},
				})
				return "lap://antigravity/" + id, p, "antigravity:jsonl:" + p
			},
			wantTexts: []string{"ConcAgy1", "ConcAgy2", "ConcAgy3"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tmp := t.TempDir()
			dbPath := filepath.Join(tmp, "lap", "state.db")
			t.Setenv("HOME", tmp)
			t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
			t.Setenv("CODEX_HOME", filepath.Join(tmp, ".codex"))
			t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, ".gemini"))
			t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
			t.Setenv("LAP_TRANSCRIPT_RETENTION_DAYS", "")

			uri, filePath, sourceID := tc.setupFunc(t, tmp)
			fi, err := os.Stat(filePath)
			if err != nil {
				t.Fatalf("stat %s: %v", filePath, err)
			}

			st, err := store.Open(ctx, dbPath)
			if err != nil {
				t.Fatalf("store.Open: %v", err)
			}
			defer st.Close()
			if err := st.UpsertSession(ctx, &store.Session{
				SessionURI: uri, Driver: tc.driver, Ownership: "observed", Status: "stopped", UpdatedAt: time.Now().UnixMilli(),
			}); err != nil {
				t.Fatalf("upsert session: %v", err)
			}

			const workers = 4
			errs := make([]error, workers)
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(workers)
			for i := 0; i < workers; i++ {
				go func(idx int) {
					defer wg.Done()
					<-start
					errs[idx] = EnsureSessionIndexed(ctx, st, uri)
				}(i)
			}
			close(start)
			wg.Wait()

			for i, wErr := range errs {
				if wErr != nil {
					t.Fatalf("%s worker[%d] returned error: %v", tc.name, i, wErr)
				}
			}

			evs, err := st.ListTranscriptEvents(ctx, uri)
			if err != nil || len(evs) != len(tc.wantTexts) {
				t.Fatalf("%s: expected %d deduplicated events, err=%v len=%d", tc.name, len(tc.wantTexts), err, len(evs))
			}
			for i, want := range tc.wantTexts {
				if evs[i].Seq != i+1 || evs[i].TextSnippet != want {
					t.Fatalf("%s[%d]: want seq=%d text=%q, got seq=%d text=%q", tc.name, i, i+1, want, evs[i].Seq, evs[i].TextSnippet)
				}
			}

			src, err := st.GetTranscriptSource(ctx, sourceID)
			if err != nil || src == nil {
				t.Fatalf("%s: missing transcript_source after concurrent sync: %v", tc.name, err)
			}
			if wantCursor := strconv.FormatInt(fi.Size(), 10); src.CursorToken != wantCursor {
				t.Fatalf("%s: cursor=%q, want %q", tc.name, src.CursorToken, wantCursor)
			}
		})
	}
}
