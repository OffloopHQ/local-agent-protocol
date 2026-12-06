package cli

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
)

type cliTestEnv struct {
	root       string
	lapHome    string
	skillPath  string
	codexHome  string
	claudeHome string
}

func setupCLITestEnv(t *testing.T) *cliTestEnv {
	t.Helper()
	tmp := t.TempDir()
	env := &cliTestEnv{
		root:       tmp,
		lapHome:    filepath.Join(tmp, "lap-home"),
		skillPath:  filepath.Join(tmp, "skills", "agents", "SKILL.md"),
		codexHome:  filepath.Join(tmp, "codex"),
		claudeHome: filepath.Join(tmp, "claude"),
	}
	t.Setenv("LAP_HOME", env.lapHome)
	t.Setenv("LAP_SKILL_PATH", env.skillPath)
	t.Setenv("LAP_CLAUDE_SKILL_PATH", filepath.Join(tmp, "claude-skills", "agents", "SKILL.md"))
	t.Setenv("CODEX_HOME", env.codexHome)
	t.Setenv("LAP_CLAUDE_HOME", env.claudeHome)
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-as"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("NO_COLOR", "1")
	return env
}

func runCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
	return runCLIWithStdin(t, "", args...)
}

func runCLIWithStdin(t *testing.T, stdinData string, args ...string) (string, error) {
	t.Helper()

	origStdout := os.Stdout
	rOut, wOut, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe stdout: %v", err)
	}
	os.Stdout = wOut

	var origStdin *os.File
	var rIn *os.File
	if stdinData != "" {
		origStdin = os.Stdin
		var wIn *os.File
		rIn, wIn, err = os.Pipe()
		if err != nil {
			os.Stdout = origStdout
			_ = rOut.Close()
			_ = wOut.Close()
			t.Fatalf("os.Pipe stdin: %v", err)
		}
		go func() {
			_, _ = io.WriteString(wIn, stdinData)
			_ = wIn.Close()
		}()
		os.Stdin = rIn
	}

	var buf bytes.Buffer
	readDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(&buf, rOut)
		close(readDone)
	}()

	cmd := NewRootCommand()
	cmd.SetOut(wOut)
	cmd.SetArgs(args)
	execErr := cmd.Execute()

	_ = wOut.Close()
	os.Stdout = origStdout
	if origStdin != nil {
		os.Stdin = origStdin
		_ = rIn.Close()
	}
	<-readDone
	_ = rOut.Close()

	return buf.String(), execErr
}

func seedSampleClaudeSession(t *testing.T, env *cliTestEnv, id, cwd, text string) string {
	t.Helper()
	projDir := filepath.Join(env.claudeHome, "projects", "-work-sample")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}
	jsonlPath := filepath.Join(projDir, id+".jsonl")
	lines := strings.Join([]string{
		`{"type":"user","sessionId":"` + id + `","cwd":"` + cwd + `","message":{"role":"user","content":"Please inspect ` + text + `"}}`,
		`{"type":"assistant","sessionId":"` + id + `","cwd":"` + cwd + `","message":{"role":"assistant","content":[{"type":"text","text":"Fixed ` + text + ` in pkg/auth.go"}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(jsonlPath, []byte(lines), 0o644); err != nil {
		t.Fatal(err)
	}
	return "lap://claude-code/" + id
}

func TestCLISystemAndOnboardingCommands(t *testing.T) {
	env := setupCLITestEnv(t)

	// 1. --version
	out, err := runCLI(t, "--version")
	if err != nil {
		t.Fatalf("--version: %v", err)
	}
	if !strings.Contains(out, "agents ") || !strings.Contains(out, "LAP v") {
		t.Fatalf("unexpected --version output: %q", out)
	}

	// 2. doctor --json and doctor --output json
	out, err = runCLI(t, "doctor", "--json")
	if err != nil {
		t.Fatalf("doctor --json: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(out), &doc); err != nil {
		t.Fatalf("unmarshal doctor --json: %v\n%s", err, out)
	}
	if doc["lapHome"] != env.lapHome {
		t.Fatalf("doctor lapHome = %v, want %s", doc["lapHome"], env.lapHome)
	}

	out2, err := runCLI(t, "doctor", "--output", "json")
	if err != nil {
		t.Fatalf("doctor --output json: %v", err)
	}
	var doc2 map[string]any
	if err := json.Unmarshal([]byte(out2), &doc2); err != nil {
		t.Fatalf("unmarshal doctor --output json: %v\n%s", err, out2)
	}

	// 3. init --dry-run vs init
	out, err = runCLI(t, "init", "--dry-run")
	if err != nil || !strings.Contains(out, "[dry-run]") {
		t.Fatalf("init --dry-run unexpected: out=%q err=%v", out, err)
	}
	if _, statErr := os.Stat(env.skillPath); !os.IsNotExist(statErr) {
		t.Fatalf("init --dry-run should not create skill stub")
	}

	out, err = runCLI(t, "init")
	if err != nil || !strings.Contains(out, "Initialized LAP state") {
		t.Fatalf("init failed: out=%q err=%v", out, err)
	}
	if _, statErr := os.Stat(env.skillPath); statErr != nil {
		t.Fatalf("init did not create skill stub: %v", statErr)
	}
	if _, statErr := os.Stat(filepath.Join(env.lapHome, "state.db")); statErr != nil {
		t.Fatalf("init did not create state.db: %v", statErr)
	}

	// 4. api list --json & api describe turn.steer
	out, err = runCLI(t, "api", "list", "--json")
	if err != nil || !strings.Contains(out, "turn.steer") {
		t.Fatalf("api list --json failed: err=%v len=%d", err, len(out))
	}
	out, err = runCLI(t, "api", "describe", "turn.steer")
	if err != nil {
		t.Fatalf("api describe turn.steer: %v", err)
	}
	var methodDesc map[string]any
	if err := json.Unmarshal([]byte(out), &methodDesc); err != nil || methodDesc["method"] != "turn.steer" {
		t.Fatalf("api describe unexpected: %s (err=%v)", out, err)
	}
	if _, err := runCLI(t, "api", "describe", "nonexistent.method"); err == nil {
		t.Fatalf("expected error for unknown LAP method")
	}

	// 5. skill
	out, err = runCLI(t, "skill")
	if err != nil || len(strings.TrimSpace(out)) < 50 {
		t.Fatalf("skill output unexpectedly short: len=%d err=%v", len(out), err)
	}

	// 6. setup --dry-run --all --json
	out, err = runCLI(t, "setup", "--dry-run", "--all", "--json")
	if err != nil {
		t.Fatalf("setup --dry-run --all --json: %v", err)
	}
	var plan map[string]any
	if err := json.Unmarshal([]byte(out), &plan); err != nil {
		t.Fatalf("unmarshal setup plan: %v\n%s", err, out)
	}
	if dryRun, _ := plan["dryRun"].(bool); !dryRun {
		t.Fatalf("expected dryRun=true in setup plan: %+v", plan)
	}
	if actions, _ := plan["actions"].([]any); len(actions) < 4 {
		t.Fatalf("expected >=4 setup actions for --all, got %+v", plan["actions"])
	}
}

func TestCLIDiscoverySyncListSearchInspectAndHandoff(t *testing.T) {
	env := setupCLITestEnv(t)

	sessURI := seedSampleClaudeSession(t, env, "11112222-3333-4444-5555-666677778888", "/work/sample-app", "oauth_refresh_token_bug")

	// 1. Cold ls --all --json with sync.lock held (verifies cold fallback without spawning child).
	lock, acquired := indexer.TryAcquireSyncLock(env.lapHome)
	if !acquired {
		t.Fatalf("expected to acquire sync lock in fresh dir")
	}
	outColdLs, err := runCLI(t, "ls", "--all", "--json")
	if err != nil {
		lock.Release()
		t.Fatalf("cold ls --all --json: %v", err)
	}
	var coldList struct {
		Sessions     []map[string]any `json:"sessions"`
		TotalMatched int              `json:"totalMatched"`
	}
	if err := json.Unmarshal([]byte(outColdLs), &coldList); err != nil {
		lock.Release()
		t.Fatalf("unmarshal cold ls: %v\n%s", err, outColdLs)
	}
	if coldList.TotalMatched < 1 {
		lock.Release()
		t.Fatalf("expected >=1 session from cold fallback ls, got %+v", coldList)
	}

	// 2. Cold search --json while sync.lock is held.
	outColdSearch, err := runCLI(t, "search", "oauth_refresh_token_bug", "--json")
	lock.Release()
	if err != nil {
		t.Fatalf("cold search --json: %v", err)
	}
	var coldHits struct {
		Hits []map[string]any `json:"hits"`
	}
	if err := json.Unmarshal([]byte(outColdSearch), &coldHits); err != nil {
		t.Fatalf("unmarshal cold search: %v\n%s", err, outColdSearch)
	}
	if len(coldHits.Hits) == 0 {
		t.Fatalf("expected >=1 hit from cold fallback search")
	}

	// 3. Warm sync --json.
	outSync, err := runCLI(t, "sync", "--json")
	if err != nil {
		t.Fatalf("sync --json: %v", err)
	}
	var syncRep map[string]any
	if err := json.Unmarshal([]byte(outSync), &syncRep); err != nil {
		t.Fatalf("unmarshal sync --json: %v\n%s", err, outSync)
	}

	// 4. Warm ls --all --json with filters (--driver, --cwd, --since valid & invalid, --limit).
	outWarmLs, err := runCLI(t, "ls", "--all", "--no-sync", "--driver", "claude-code", "--cwd", "sample-app", "--since", "7d", "--limit", "1", "--json")
	if err != nil {
		t.Fatalf("warm ls filtered: %v", err)
	}
	var warmList struct {
		Sessions     []map[string]any `json:"sessions"`
		TotalMatched int              `json:"totalMatched"`
	}
	if err := json.Unmarshal([]byte(outWarmLs), &warmList); err != nil {
		t.Fatalf("unmarshal warm ls: %v\n%s", err, outWarmLs)
	}
	if len(warmList.Sessions) != 1 || warmList.TotalMatched != 1 {
		t.Fatalf("unexpected warm ls filtered result: %+v", warmList)
	}
	if _, err := runCLI(t, "ls", "--all", "--since", "not-a-valid-since", "--json"); err == nil {
		t.Fatalf("expected error on invalid --since")
	}

	// 5. Warm search --json.
	outWarmSearch, err := runCLI(t, "search", "oauth_refresh_token_bug", "--no-sync", "--json")
	if err != nil {
		t.Fatalf("warm search: %v", err)
	}
	var warmHits struct {
		Hits []map[string]any `json:"hits"`
	}
	if err := json.Unmarshal([]byte(outWarmSearch), &warmHits); err != nil || len(warmHits.Hits) == 0 {
		t.Fatalf("warm search expected >=1 hit, got out=%s err=%v", outWarmSearch, err)
	}

	// 6. inspect across all 5 views.
	for _, view := range []string{"summary", "outline", "slice", "files", "media"} {
		args := []string{"inspect", sessURI, "--view", view, "--json"}
		if view == "slice" {
			args = append(args, "--turns", "1:2")
		}
		outInsp, err := runCLI(t, args...)
		if err != nil {
			t.Fatalf("inspect --view %s: %v", view, err)
		}
		var parsed map[string]any
		if err := json.Unmarshal([]byte(outInsp), &parsed); err != nil || parsed["view"] != view {
			t.Fatalf("inspect --view %s unexpected output: %s (err=%v)", view, outInsp, err)
		}
	}

	// 7. handoff --to codex --json
	outHandoff, err := runCLI(t, "handoff", sessURI, "--to", "codex", "--json")
	if err != nil {
		t.Fatalf("handoff: %v", err)
	}
	var pkt map[string]any
	if err := json.Unmarshal([]byte(outHandoff), &pkt); err != nil || pkt["sourceUri"] != sessURI {
		t.Fatalf("handoff unexpected output: %s (err=%v)", outHandoff, err)
	}
}

func TestCLIMailboxTasksHookCheckAndMockLifecycle(t *testing.T) {
	env := setupCLITestEnv(t)

	// 1. send -> inbox -> inbox --ack
	targetURI := "lap://claude-code/peer-target-1"
	outSend, err := runCLI(t, "send", targetURI, "hello from cli test", "--from", "lap://cli/tester", "--delivery", "queue", "--json")
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	var sendRes map[string]any
	if err := json.Unmarshal([]byte(outSend), &sendRes); err != nil || sendRes["deliveryActual"] != "queued_mailbox" {
		t.Fatalf("send unexpected: %s (err=%v)", outSend, err)
	}

	outInbox, err := runCLI(t, "inbox", targetURI, "--json")
	if err != nil {
		t.Fatalf("inbox: %v", err)
	}
	var inboxRes struct {
		Messages []map[string]any `json:"messages"`
	}
	if err := json.Unmarshal([]byte(outInbox), &inboxRes); err != nil || len(inboxRes.Messages) != 1 {
		t.Fatalf("inbox expected 1 message, got %s (err=%v)", outInbox, err)
	}

	outAck, err := runCLI(t, "inbox", targetURI, "--ack", "--json")
	if err != nil {
		t.Fatalf("inbox --ack: %v", err)
	}
	if !strings.Contains(outAck, "hello from cli test") {
		t.Fatalf("inbox --ack expected message body, got %s", outAck)
	}

	outAfterAck, err := runCLI(t, "inbox", targetURI, "--json")
	if err != nil {
		t.Fatalf("inbox after ack: %v", err)
	}
	var afterAck struct {
		Messages []map[string]any `json:"messages"`
	}
	if err := json.Unmarshal([]byte(outAfterAck), &afterAck); err != nil || len(afterAck.Messages) != 0 {
		t.Fatalf("expected 0 messages after ack, got %s", outAfterAck)
	}

	// 2. task create / claim / update / list
	outTaskCreate, err := runCLI(t, "task", "create", "--team", "qa", "--subject", "Verify CLI", "--json")
	if err != nil {
		t.Fatalf("task create: %v", err)
	}
	var createdTask struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(outTaskCreate), &createdTask); err != nil || createdTask.ID == "" {
		t.Fatalf("task create unexpected: %s (err=%v)", outTaskCreate, err)
	}

	outClaim, err := runCLI(t, "task", "claim", createdTask.ID, "--owner", "lap://mock/worker")
	if err != nil || !strings.Contains(outClaim, `"claimed": true`) {
		t.Fatalf("task claim unexpected: %s (err=%v)", outClaim, err)
	}

	outUpdate, err := runCLI(t, "task", "update", createdTask.ID, "--status", "completed", "--result", `{"passed":true}`)
	if err != nil || !strings.Contains(outUpdate, `"completed"`) {
		t.Fatalf("task update unexpected: %s (err=%v)", outUpdate, err)
	}

	outTaskList, err := runCLI(t, "task", "list", "--team", "qa", "--status", "completed", "--json")
	if err != nil || !strings.Contains(outTaskList, createdTask.ID) {
		t.Fatalf("task list unexpected: %s (err=%v)", outTaskList, err)
	}

	// 3. hook-check with JSON stdin
	hookInput := `{"session_id":"claude-hook-99","cwd":"` + filepath.ToSlash(env.root) + `","hook_event_name":"PreToolUse"}`
	if _, err := runCLIWithStdin(t, hookInput, "hook-check", "--event", "PreToolUse"); err != nil {
		t.Fatalf("hook-check: %v", err)
	}

	// 4. spawn -> wait -> stop with driver="mock"
	outSpawn, err := runCLI(t, "spawn", "--driver", "mock", "--role", "tester", "--cwd", env.root, "--prompt", "ping mock", "--json")
	if err != nil {
		t.Fatalf("spawn mock: %v", err)
	}
	var spawnRes struct {
		SessionURI string `json:"sessionUri"`
		Output     string `json:"output"`
	}
	if err := json.Unmarshal([]byte(outSpawn), &spawnRes); err != nil || spawnRes.SessionURI == "" {
		t.Fatalf("spawn unexpected: %s (err=%v)", outSpawn, err)
	}

	outWait, err := runCLI(t, "wait", spawnRes.SessionURI, "--timeout", "2s", "--json")
	if err != nil {
		t.Fatalf("wait mock: %v", err)
	}
	var waitRes map[string]any
	if err := json.Unmarshal([]byte(outWait), &waitRes); err != nil || waitRes["timedOut"] != false {
		t.Fatalf("wait unexpected: %s (err=%v)", outWait, err)
	}

	outStop, err := runCLI(t, "stop", spawnRes.SessionURI, "--json")
	if err != nil {
		t.Fatalf("stop mock: %v", err)
	}
	var stopRes map[string]any
	if err := json.Unmarshal([]byte(outStop), &stopRes); err != nil || stopRes["stopped"] != true {
		t.Fatalf("stop unexpected: %s (err=%v)", outStop, err)
	}
}
