package indexer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func setupIsolatedEnv(t *testing.T) (codexHome, claudeHome, claudeAppSupport, geminiHome string, st *store.Store) {
	t.Helper()
	root := t.TempDir()
	codexHome = filepath.Join(root, "codex")
	claudeHome = filepath.Join(root, "claude")
	claudeAppSupport = filepath.Join(root, "claude-appsupport")
	geminiHome = filepath.Join(root, "gemini")

	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("LAP_CLAUDE_APPSUPPORT", claudeAppSupport)
	t.Setenv("LAP_GEMINI_HOME", geminiHome)
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(root, "opencode"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", filepath.Join(root, "grokbot-app"))
	t.Setenv("LAP_GROKBOT_HOME", filepath.Join(root, "grokbot"))
	t.Setenv("LAP_DSH_HOME", filepath.Join(root, "dsh"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")

	dbPath := filepath.Join(root, "lap", "state.db")
	var err error
	st, err = store.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return codexHome, claudeHome, claudeAppSupport, geminiHome, st
}

func TestCodexIncrementalByteOffsetResume(t *testing.T) {
	codexHome, _, _, _, st := setupIsolatedEnv(t)
	ctx := context.Background()

	sessDir := filepath.Join(codexHome, "sessions", "2026", "12", "05")
	if err := os.MkdirAll(sessDir, 0o755); err != nil {
		t.Fatal(err)
	}
	jsonlPath := filepath.Join(sessDir, "rollout-codex-inc-1.jsonl")

	lineMeta := `{"timestamp":"2026-12-05T10:00:00Z","type":"session_meta","payload":{"id":"codex-inc-1","cwd":"/tmp/demo-repo","git":{"branch":"feat/indexer"}}}` + "\n"
	line1 := `{"timestamp":"2026-12-05T10:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Implement incremental byte offset resume"}]}}` + "\n"

	if err := os.WriteFile(jsonlPath, []byte(lineMeta+line1), 0o644); err != nil {
		t.Fatal(err)
	}

	rep1, err := SyncAll(ctx, st, SyncOptions{})
	if err != nil {
		t.Fatalf("first SyncAll failed: %v", err)
	}
	if rep1.EventsIndexed != 1 {
		t.Fatalf("expected 1 event indexed on first sync, got %d (warnings=%v)", rep1.EventsIndexed, rep1.Warnings)
	}

	// Re-sync without changes -> 0 new events.
	repNoop, err := SyncAll(ctx, st, SyncOptions{})
	if err != nil {
		t.Fatalf("noop SyncAll failed: %v", err)
	}
	if repNoop.EventsIndexed != 0 {
		t.Fatalf("expected 0 events on noop sync, got %d", repNoop.EventsIndexed)
	}

	// Append a second event line -> only 1 new event should be indexed, no duplicates!
	line2 := `{"timestamp":"2026-12-05T10:00:02Z","type":"response_item","payload":{"type":"function_call","name":"apply_patch","call_id":"call_42","arguments":"{\"file_path\":\"core-go/internal/indexer/codex_sync.go\"}"}}` + "\n"
	f, err := os.OpenFile(jsonlPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(line2); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	rep2, err := SyncAll(ctx, st, SyncOptions{})
	if err != nil {
		t.Fatalf("second SyncAll failed: %v", err)
	}
	if rep2.EventsIndexed != 1 {
		t.Fatalf("expected exactly 1 new event indexed after append, got %d", rep2.EventsIndexed)
	}

	events, err := st.ListTranscriptEvents(ctx, "lap://codex/codex-inc-1")
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 total events (no duplicates), got %d", len(events))
	}
	if events[0].RawOffset != int64(len(lineMeta)) {
		t.Errorf("event 0 raw_offset = %d, want %d", events[0].RawOffset, len(lineMeta))
	}
	if events[1].RawOffset != int64(len(lineMeta)+len(line1)) {
		t.Errorf("event 1 raw_offset = %d, want %d", events[1].RawOffset, len(lineMeta)+len(line1))
	}
	if events[1].ToolName != "apply_patch" || !strings.Contains(events[1].FilesTouched, "codex_sync.go") {
		t.Errorf("unexpected tool event metadata: tool=%q files=%q", events[1].ToolName, events[1].FilesTouched)
	}

	// Verify slice inspection reads exact raw JSONL line from disk.
	sliceRes, err := st.InspectTranscript(ctx, "lap://codex/codex-inc-1", "slice", 2, 2, 4096)
	if err != nil {
		t.Fatalf("inspect slice: %v", err)
	}
	sliceEvents, _ := sliceRes["events"].([]map[string]any)
	if len(sliceEvents) != 1 {
		t.Fatalf("expected 1 sliced event, got %d", len(sliceEvents))
	}
	gotContent, _ := sliceEvents[0]["content"].(string)
	wantContent := strings.TrimRight(line2, "\n")
	if gotContent != wantContent {
		t.Errorf("slice content mismatch:\ngot:  %s\nwant: %s", gotContent, wantContent)
	}
}

func TestCodexReadOnlyStateSQLiteSync(t *testing.T) {
	codexHome, _, _, _, st := setupIsolatedEnv(t)
	ctx := context.Background()

	if err := os.MkdirAll(filepath.Join(codexHome, "app-server-daemon"), 0o755); err != nil {
		t.Fatal(err)
	}

	stateDBPath := filepath.Join(codexHome, "state_5.sqlite")
	srcDB, err := sql.Open("sqlite", "file:"+stateDBPath)
	if err != nil {
		t.Fatalf("create state_5.sqlite: %v", err)
	}
	_, err = srcDB.Exec(`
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
		);
		INSERT INTO threads VALUES (
			'thr-loaded-1', '/tmp/r1.jsonl', '/work/repo-a', 'Active thread', 0,
			'main', 'git@github.com:org/repo-a.git', '/root/worker-1', 1764900000000, 'Fixing bug'
		);
		INSERT INTO threads VALUES (
			'thr-stopped-2', '/tmp/r2.jsonl', '/work/repo-b', 'Archived thread', 1,
			'feat/x', 'git@github.com:org/repo-b.git', '', 1764800000000, 'Old task'
		);
	`)
	if err != nil {
		_ = srcDB.Close()
		t.Fatalf("seed threads: %v", err)
	}
	if err := srcDB.Close(); err != nil {
		t.Fatal(err)
	}

	// Mark thr-loaded-1 as loaded in app-server-daemon/loaded-threads.json.
	loadedPath := filepath.Join(codexHome, "app-server-daemon", "loaded-threads.json")
	if err := os.WriteFile(loadedPath, []byte(`["thr-loaded-1"]`), 0o644); err != nil {
		t.Fatal(err)
	}

	beforeBytes, err := os.ReadFile(stateDBPath)
	if err != nil {
		t.Fatal(err)
	}
	beforeHash := sha256.Sum256(beforeBytes)

	rep, err := SyncAll(ctx, st, SyncOptions{})
	if err != nil {
		t.Fatalf("SyncAll failed: %v", err)
	}
	if rep.SessionsUpserted < 2 {
		t.Fatalf("expected at least 2 sessions upserted, got %d (warnings=%v)", rep.SessionsUpserted, rep.Warnings)
	}

	// Verify source sqlite DB was strictly read-only (zero byte mutations).
	afterBytes, err := os.ReadFile(stateDBPath)
	if err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(afterBytes) != beforeHash {
		t.Fatalf("state_5.sqlite was mutated during read-only sync!")
	}

	s1, err := st.GetSession(ctx, "lap://codex/thr-loaded-1")
	if err != nil {
		t.Fatalf("get thr-loaded-1: %v", err)
	}
	if s1.Ownership != "attached" || s1.Status != "idle" {
		t.Errorf("loaded thread ownership/status = %s/%s, want attached/idle", s1.Ownership, s1.Status)
	}
	if s1.Cwd != "/work/repo-a" || s1.GitBranch != "main" || s1.Path != "/root/worker-1" {
		t.Errorf("unexpected loaded thread metadata: %+v", s1)
	}

	s2, err := st.GetSession(ctx, "lap://codex/thr-stopped-2")
	if err != nil {
		t.Fatalf("get thr-stopped-2: %v", err)
	}
	if s2.Ownership != "observed" || s2.Status != "stopped" {
		t.Errorf("unloaded thread ownership/status = %s/%s, want observed/stopped", s2.Ownership, s2.Status)
	}
}

func TestClaudeCoworkGeminiFTSInspectAndHandoff(t *testing.T) {
	_, claudeHome, claudeAppSupport, geminiHome, st := setupIsolatedEnv(t)
	ctx := context.Background()

	// Create a real temp git repo so BuildHandoff captures `git diff --stat`.
	repoDir := filepath.Join(t.TempDir(), "sample-repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	initGitRepoWithDirtyDiff(t, repoDir)

	// 1. Claude Code project JSONL (with user, assistant text/thinking/tool_use/tool_result, sidechain).
	projDir := filepath.Join(claudeHome, "projects", "-tmp-sample-repo")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}
	claudeJSONL := filepath.Join(projDir, "cc-sess-1.jsonl")
	ccLine1 := mustMarshalJSONLine(t, map[string]any{
		"type":      "user",
		"sessionId": "cc-sess-1",
		"uuid":      "turn-1",
		"cwd":       repoDir,
		"gitBranch": "feat/handoff",
		"timestamp": "2026-12-05T11:00:00Z",
		"message": map[string]any{
			"role":    "user",
			"content": "Refactor the quantumflux parser in main.go",
		},
	})
	ccLine2 := mustMarshalJSONLine(t, map[string]any{
		"type":        "assistant",
		"sessionId":   "cc-sess-1",
		"uuid":        "turn-2",
		"isSidechain": true,
		"agentName":   "refactor-worker",
		"timestamp":   "2026-12-05T11:00:05Z",
		"message": map[string]any{
			"role": "assistant",
			"content": []any{
				map[string]any{"type": "thinking", "thinking": "Checking main.go structure"},
				map[string]any{"type": "tool_use", "name": "Edit", "input": map[string]any{"file_path": filepath.Join(repoDir, "main.go")}},
				map[string]any{"type": "text", "text": "Updated quantumflux parser and verified tests."},
			},
		},
	})
	ccLine3 := mustMarshalJSONLine(t, map[string]any{
		"type":      "user",
		"sessionId": "cc-sess-1",
		"uuid":      "turn-3",
		"timestamp": "2026-12-05T11:00:06Z",
		"message": map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "tool_result", "content": "File edited successfully"},
			},
		},
	})
	if err := os.WriteFile(claudeJSONL, []byte(ccLine1+ccLine2+ccLine3), 0o644); err != nil {
		t.Fatal(err)
	}

	// 2. Claude Desktop Code Tab metadata JSON + a .key file that must never be touched.
	desktopDir := filepath.Join(claudeAppSupport, "claude-code-sessions", "ws-1")
	if err := os.MkdirAll(desktopDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(desktopDir, "secret.key"), []byte("DO_NOT_READ"), 0o600); err != nil {
		t.Fatal(err)
	}
	desktopMeta := `{"cliSessionId":"cc-desktop-9","cwd":"/work/desktop-app","gitBranch":"dev","title":"Desktop Tab Session"}`
	if err := os.WriteFile(filepath.Join(desktopDir, "cc-desktop-9.json"), []byte(desktopMeta), 0o644); err != nil {
		t.Fatal(err)
	}

	// 3. Claude Cowork audit JSONL.
	coworkDir := filepath.Join(claudeAppSupport, "local-agent-mode-sessions", "cw-1")
	if err := os.MkdirAll(coworkDir, 0o755); err != nil {
		t.Fatal(err)
	}
	coworkJSONL := filepath.Join(coworkDir, "audit.jsonl")
	coworkLine := mustMarshalJSONLine(t, map[string]any{
		"type":      "assistant",
		"sessionId": "cw-sess-7",
		"cwd":       "/work/cowork",
		"timestamp": "2026-12-05T12:00:00Z",
		"message": map[string]any{
			"role":    "assistant",
			"content": "Completed cowork nebulasync audit report.",
		},
	})
	if err := os.WriteFile(coworkJSONL, []byte(coworkLine), 0o644); err != nil {
		t.Fatal(err)
	}

	// 4. Gemini CLI chat JSON.
	geminiChatsDir := filepath.Join(geminiHome, "tmp", "projhash123", "chats")
	if err := os.MkdirAll(geminiChatsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	geminiJSON := filepath.Join(geminiChatsDir, "gem-sess-1.json")
	geminiDoc := `{
		"sessionId": "gem-sess-1",
		"cwd": "/work/gemini-proj",
		"messages": [
			{"id":"m1","type":"user","content":"Summarize hyperion metrics","timestamp":"2026-12-05T12:30:00Z"},
			{"id":"m2","type":"gemini","content":"Hyperion metrics look healthy.","timestamp":"2026-12-05T12:30:02Z"}
		]
	}`
	if err := os.WriteFile(geminiJSON, []byte(geminiDoc), 0o644); err != nil {
		t.Fatal(err)
	}

	rep, err := SyncAll(ctx, st, SyncOptions{})
	if err != nil {
		t.Fatalf("SyncAll failed: %v", err)
	}
	if rep.EventsIndexed < 8 {
		t.Fatalf("expected >= 8 events indexed across claude+cowork+gemini, got %d (warnings=%v)", rep.EventsIndexed, rep.Warnings)
	}

	// Verify Claude Code session + sidechain path.
	ccSess, err := st.GetSession(ctx, "lap://claude-code/cc-sess-1")
	if err != nil {
		t.Fatalf("get cc-sess-1: %v", err)
	}
	if ccSess.Path != "/root/refactor-worker" {
		t.Errorf("sidechain path = %q, want /root/refactor-worker", ccSess.Path)
	}
	if ccSess.GitBranch != "feat/handoff" || ccSess.Cwd != repoDir {
		t.Errorf("unexpected ccSess metadata: %+v", ccSess)
	}

	// Verify Desktop metadata session.
	if _, err := st.GetSession(ctx, "lap://claude-code/cc-desktop-9"); err != nil {
		t.Fatalf("expected desktop session lap://claude-code/cc-desktop-9: %v", err)
	}

	// Verify Cowork session.
	cwSess, err := st.GetSession(ctx, "lap://claude-cowork/cw-sess-7")
	if err != nil {
		t.Fatalf("get cowork session: %v", err)
	}
	if cwSess.Ownership != "observed" || cwSess.Driver != "claude-cowork" {
		t.Errorf("unexpected cowork session: %+v", cwSess)
	}

	// Verify Gemini session and mtime_ms cursor idempotency.
	if _, err := st.GetSession(ctx, "lap://gemini-cli/gem-sess-1"); err != nil {
		t.Fatalf("get gemini session: %v", err)
	}
	repAgain, err := SyncAll(ctx, st, SyncOptions{})
	if err != nil {
		t.Fatalf("second SyncAll failed: %v", err)
	}
	if repAgain.EventsIndexed != 0 {
		t.Fatalf("expected 0 events on idempotent re-sync, got %d", repAgain.EventsIndexed)
	}

	// Verify FTS5 search across Claude Code, Cowork, and Gemini.
	for _, tc := range []struct {
		query   string
		wantURI string
	}{
		{"quantumflux", "lap://claude-code/cc-sess-1"},
		{"nebulasync", "lap://claude-cowork/cw-sess-7"},
		{"hyperion", "lap://gemini-cli/gem-sess-1"},
	} {
		hits, err := st.SearchTranscripts(ctx, tc.query, 10)
		if err != nil {
			t.Fatalf("SearchTranscripts(%q) failed: %v", tc.query, err)
		}
		if len(hits) == 0 || hits[0].SessionURI != tc.wantURI {
			t.Errorf("SearchTranscripts(%q) = %+v, want session %s", tc.query, hits, tc.wantURI)
		}
	}

	// Verify InspectTranscript("slice") returns exact raw JSONL line from disk.
	sliceRes, err := st.InspectTranscript(ctx, "lap://claude-code/cc-sess-1", "slice", 1, 1, 4096)
	if err != nil {
		t.Fatalf("InspectTranscript slice failed: %v", err)
	}
	sliceEvents, _ := sliceRes["events"].([]map[string]any)
	if len(sliceEvents) != 1 {
		t.Fatalf("expected 1 slice event, got %d", len(sliceEvents))
	}
	if got, _ := sliceEvents[0]["content"].(string); got != strings.TrimRight(ccLine1, "\n") {
		t.Errorf("slice content mismatch:\ngot:  %s\nwant: %s", got, strings.TrimRight(ccLine1, "\n"))
	}

	// Verify BuildHandoff produces structured packet with git diff --stat and MarkdownPrompt within budget.
	pkt, err := BuildHandoff(ctx, st, "lap://claude-code/cc-sess-1", "codex", 1000)
	if err != nil {
		t.Fatalf("BuildHandoff failed: %v", err)
	}
	if pkt.SourceURI != "lap://claude-code/cc-sess-1" || pkt.TargetDriver != "codex" {
		t.Errorf("unexpected handoff header: %+v", pkt)
	}
	if len(pkt.TouchedFiles) != 1 || !strings.HasSuffix(pkt.TouchedFiles[0], "main.go") {
		t.Errorf("unexpected TouchedFiles: %v", pkt.TouchedFiles)
	}
	if !strings.Contains(pkt.DiffStat, "main.go") {
		t.Errorf("expected DiffStat to mention main.go, got %q", pkt.DiffStat)
	}
	if len(pkt.RecentEvents) == 0 {
		t.Errorf("expected non-empty RecentEvents")
	}
	if len(pkt.MarkdownPrompt) == 0 || len(pkt.MarkdownPrompt) > 1000*4 {
		t.Errorf("MarkdownPrompt length %d out of budget (max %d)", len(pkt.MarkdownPrompt), 1000*4)
	}
	if !strings.Contains(pkt.MarkdownPrompt, "# Session Handoff") || !strings.Contains(pkt.MarkdownPrompt, "quantumflux") {
		t.Errorf("MarkdownPrompt missing expected sections:\n%s", pkt.MarkdownPrompt)
	}
}

func mustMarshalJSONLine(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b) + "\n"
}

func initGitRepoWithDirtyDiff(t *testing.T, dir string) {
	t.Helper()
	runGit := func(args ...string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGit("init")
	runGit("config", "user.email", "test@example.com")
	runGit("config", "user.name", "Test")
	mainFile := filepath.Join(dir, "main.go")
	if err := os.WriteFile(mainFile, []byte("package main\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "main.go")
	runGit("commit", "-m", "init")
	if err := os.WriteFile(mainFile, []byte("package main\n// updated\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}
