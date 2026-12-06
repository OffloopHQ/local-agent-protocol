package engine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/workflow"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/worktree"
)

func setupEngineTestEnv(t *testing.T) (*store.Store, *runtime.Manager, string) {
	t.Helper()
	tmp := t.TempDir()
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap-home"))
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-as"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")

	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "lap-home", "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	mgr := runtime.NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(context.Background()) })

	return st, mgr, tmp
}

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	repo := t.TempDir()
	runGit := func(args ...string) {
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGit("init")
	runGit("config", "user.email", "test@example.com")
	runGit("config", "user.name", "LAP Test")
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "initial commit")
	return repo
}

func TestParseGateArg(t *testing.T) {
	g, err := ParseGateArg("   ")
	if err != nil || g != nil {
		t.Fatalf("empty gate: got (%+v, %v), want (nil, nil)", g, err)
	}

	g, err = ParseGateArg("go test ./...")
	if err != nil || g == nil || g.Command != "go test ./..." || g.MaxRetries != 2 {
		t.Fatalf("shell gate unexpected: (%+v, %v)", g, err)
	}

	g, err = ParseGateArg(`{"command":"make verify","maxRetries":4}`)
	if err != nil || g == nil || g.Command != "make verify" || g.MaxRetries != 4 {
		t.Fatalf("json gate unexpected: (%+v, %v)", g, err)
	}

	if _, err := ParseGateArg(`{"command": bad`); err == nil {
		t.Fatalf("expected error for invalid JSON gate")
	}
}

func TestParseSchemaArg(t *testing.T) {
	s, err := ParseSchemaArg("")
	if err != nil || s != nil {
		t.Fatalf("empty schema: got (%+v, %v), want (nil, nil)", s, err)
	}

	s, err = ParseSchemaArg(`{"type":"object","required":["ok"]}`)
	if err != nil || s == nil || s["type"] != "object" {
		t.Fatalf("valid schema unexpected: (%+v, %v)", s, err)
	}

	if _, err := ParseSchemaArg(`{invalid`); err == nil {
		t.Fatalf("expected error for invalid JSON schema")
	}
}

func TestAttachAndExtractWorktreeMeta(t *testing.T) {
	st, _, _ := setupEngineTestEnv(t)
	ctx := context.Background()

	if ExtractWorktreeMeta(nil) != nil {
		t.Fatalf("expected nil for nil session")
	}
	if ExtractWorktreeMeta(&store.Session{CapabilitiesJSON: ""}) != nil {
		t.Fatalf("expected nil for empty capabilities")
	}
	if ExtractWorktreeMeta(&store.Session{CapabilitiesJSON: "{bad"}) != nil {
		t.Fatalf("expected nil for malformed capabilities")
	}
	if ExtractWorktreeMeta(&store.Session{CapabilitiesJSON: `{"worktree":{"branch":"lap/x"}}`}) != nil {
		t.Fatalf("expected nil when path/repoDir missing")
	}

	uri := "lap://mock/wt-meta-1"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       uri,
		Driver:           "mock",
		Ownership:        "managed",
		Status:           "idle",
		CapabilitiesJSON: `{"title":"Keep me"}`,
	}); err != nil {
		t.Fatal(err)
	}

	h := &worktree.Handle{
		RepoDir:    "/repo",
		Path:       "/repo-wt",
		Branch:     "lap/test-1",
		BaseCommit: "abc123",
	}
	if err := AttachWorktreeMeta(ctx, st, uri, h); err != nil {
		t.Fatalf("AttachWorktreeMeta: %v", err)
	}
	sess, err := st.GetSession(ctx, uri)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	got := ExtractWorktreeMeta(sess)
	if got == nil || got.RepoDir != "/repo" || got.Path != "/repo-wt" || got.Branch != "lap/test-1" || got.BaseCommit != "abc123" {
		t.Fatalf("ExtractWorktreeMeta mismatch: %+v", got)
	}
	var caps map[string]any
	if err := json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps); err != nil || caps["title"] != "Keep me" {
		t.Fatalf("existing capabilities lost: %s", sess.CapabilitiesJSON)
	}
}

func TestStepExecutorRunStepSharedWorktreeKeepAliveAndReuse(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	ctx := context.Background()
	execStep := &StepExecutor{Store: st, Manager: mgr}

	// 1. Shared mode (auto-stops session).
	res1, err := execStep.RunStep(ctx, workflow.StepRequest{
		Driver:        "mock",
		Role:          "worker",
		Cwd:           tmp,
		Prompt:        "first shared turn",
		WorkspaceMode: "shared",
	})
	if err != nil {
		t.Fatalf("RunStep shared: %v", err)
	}
	if res1.SessionURI == "" || res1.Output == "" {
		t.Fatalf("unexpected shared result: %+v", res1)
	}

	// 2. KeepAlive + reuse across turns + FinalizeStep.
	resKA, err := execStep.RunStep(ctx, workflow.StepRequest{
		Driver:        "mock",
		Role:          "reusable",
		Cwd:           tmp,
		Prompt:        "turn one",
		WorkspaceMode: "shared",
		KeepAlive:     true,
	})
	if err != nil {
		t.Fatalf("RunStep keepAlive: %v", err)
	}
	resReuse, err := execStep.RunStep(ctx, workflow.StepRequest{
		SessionURI: resKA.SessionURI,
		Cwd:        tmp,
		Prompt:     "turn two",
	})
	if err != nil {
		t.Fatalf("RunStep reuse: %v", err)
	}
	if resReuse.SessionURI != resKA.SessionURI || resReuse.Output == "" {
		t.Fatalf("unexpected reused step result: %+v", resReuse)
	}
	if _, err := execStep.FinalizeStep(ctx, resKA.SessionURI); err != nil {
		t.Fatalf("FinalizeStep: %v", err)
	}

	// 3. git_worktree mode in a temp git repo.
	repo := initTempGitRepo(t)
	resWT, err := execStep.RunStep(ctx, workflow.StepRequest{
		Driver:        "mock",
		Role:          "isolated",
		Cwd:           repo,
		Prompt:        "worktree turn",
		WorkspaceMode: "git_worktree",
	})
	if err != nil {
		t.Fatalf("RunStep git_worktree: %v", err)
	}
	if resWT.WorkspaceDir == repo || resWT.WorkspaceDir == "" {
		t.Fatalf("expected isolated worktree dir != repo (%s), got %q", repo, resWT.WorkspaceDir)
	}
	if _, statErr := os.Stat(resWT.WorkspaceDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected clean worktree %s to be pruned on auto finalize", resWT.WorkspaceDir)
	}
}

func TestWaitForCompletionAndLatestSessionOutput(t *testing.T) {
	st, mgr, _ := setupEngineTestEnv(t)
	ctx := context.Background()

	// 1. Already stopped session with transcript output (including >2000-char truncation check).
	stoppedURI := "lap://mock/stopped-1"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: stoppedURI,
		Driver:     "mock",
		Ownership:  "managed",
		Status:     "stopped",
		UpdatedAt:  time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	longText := strings.Repeat("x", 2200)
	if err := st.InsertTranscriptEvent(ctx, &store.TranscriptEvent{
		SessionURI:  stoppedURI,
		Seq:         1,
		Role:        "assistant",
		Kind:        "message",
		TextSnippet: longText,
		RawFile:     "",
	}); err != nil {
		t.Fatal(err)
	}
	resStopped, err := WaitForCompletion(ctx, st, mgr, WatchOptions{
		SessionURI:   stoppedURI,
		Timeout:      2 * time.Second,
		PollInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("WaitForCompletion stopped: %v", err)
	}
	if resStopped.TimedOut || resStopped.Session.Status != "stopped" {
		t.Fatalf("unexpected stopped watch result: %+v", resStopped)
	}
	if len(resStopped.LatestOutput) != 2000 || !strings.HasSuffix(resStopped.LatestOutput, "...") {
		t.Fatalf("expected truncated 2000-char LatestOutput, got len=%d", len(resStopped.LatestOutput))
	}

	// 2. Running -> stopped transition from goroutine.
	transURI := "lap://mock/transition-1"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: transURI,
		Driver:     "mock",
		Ownership:  "managed",
		Status:     "running",
		UpdatedAt:  time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(60 * time.Millisecond)
		_ = st.InsertTranscriptEvent(context.Background(), &store.TranscriptEvent{
			SessionURI:  transURI,
			Seq:         1,
			Role:        "assistant",
			Kind:        "message",
			TextSnippet: "completed cleanly",
			RawFile:     "",
		})
		_ = st.UpsertSession(context.Background(), &store.Session{
			SessionURI: transURI,
			Driver:     "mock",
			Ownership:  "managed",
			Status:     "stopped",
			UpdatedAt:  time.Now().UnixMilli(),
		})
	}()
	resTrans, err := WaitForCompletion(ctx, st, mgr, WatchOptions{
		SessionURI:   transURI,
		Timeout:      2 * time.Second,
		PollInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("WaitForCompletion transition: %v", err)
	}
	if resTrans.TimedOut || resTrans.Session.Status != "stopped" || resTrans.LatestOutput != "completed cleanly" {
		t.Fatalf("unexpected transition result: %+v", resTrans)
	}

	// 3. Timeout on running session.
	runURI := "lap://mock/still-running"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: runURI,
		Driver:     "mock",
		Ownership:  "managed",
		Status:     "running",
		UpdatedAt:  time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	resTO, err := WaitForCompletion(ctx, st, mgr, WatchOptions{
		SessionURI:   runURI,
		Timeout:      70 * time.Millisecond,
		PollInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("WaitForCompletion timeout: %v", err)
	}
	if !resTO.TimedOut || resTO.Session.Status != "running" {
		t.Fatalf("expected timed out running result, got %+v", resTO)
	}

	// 4. Context cancel.
	cctx, cancel := context.WithCancel(ctx)
	go func() {
		time.Sleep(40 * time.Millisecond)
		cancel()
	}()
	_, err = WaitForCompletion(cctx, st, mgr, WatchOptions{
		SessionURI:   runURI,
		Timeout:      5 * time.Second,
		PollInterval: 20 * time.Millisecond,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestDeliverWatchNotificationAndDescribeNotifyChannel(t *testing.T) {
	st, mgr, tmp := setupEngineTestEnv(t)
	ctx := context.Background()

	// No-op guards.
	if d, id, err := DeliverWatchNotification(ctx, st, mgr, nil, "lap://mock/a"); err != nil || d != "" || id != "" {
		t.Fatalf("expected no-op for nil res, got (%q, %q, %v)", d, id, err)
	}
	if d, id, err := DeliverWatchNotification(ctx, st, mgr, &WatchResult{}, ""); err != nil || d != "" || id != "" {
		t.Fatalf("expected no-op for empty recipient, got (%q, %q, %v)", d, id, err)
	}

	// 1. Live .sock push to a hosted mock session.
	hosted, err := mgr.StartHostedSession(ctx, runtime.SpawnRequest{
		Driver: "mock",
		Role:   "recipient",
		Cwd:    tmp,
		Prompt: "ready",
	})
	if err != nil {
		t.Fatalf("StartHostedSession: %v", err)
	}
	watchRes := &WatchResult{
		Session: store.SessionSummary{
			SessionURI: "lap://mock/worker-9",
			Status:     "stopped",
			Title:      "Build check",
		},
		LatestOutput: "All tests passed",
	}
	delivery, msgID, err := DeliverWatchNotification(ctx, st, mgr, watchRes, hosted.SessionURI)
	if err != nil {
		t.Fatalf("DeliverWatchNotification live: %v", err)
	}
	if delivery != "pushed_live" || msgID == "" {
		t.Fatalf("expected pushed_live with msgID, got (%q, %q)", delivery, msgID)
	}

	// 2. Durable SQLite mailbox fallback (observed claude-code session, no socket).
	claudeURI := "lap://claude-code/obs-claude-1"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: claudeURI,
		Driver:     "claude-code",
		Ownership:  "observed",
		Status:     "idle",
		UpdatedAt:  time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	delivery2, msgID2, err := DeliverWatchNotification(ctx, st, mgr, watchRes, claudeURI)
	if err != nil {
		t.Fatalf("DeliverWatchNotification mailbox: %v", err)
	}
	if delivery2 != "queued_mailbox" || msgID2 == "" {
		t.Fatalf("expected queued_mailbox, got (%q, %q)", delivery2, msgID2)
	}
	inbox, err := st.InboxMessages(ctx, claudeURI, 10)
	if err != nil || len(inbox) != 1 || !strings.Contains(inbox[0].Body, "All tests passed") {
		t.Fatalf("expected watch notification in mailbox, got %+v err=%v", inbox, err)
	}

	// 3. Fallback when mgr == nil.
	delivery3, msgID3, err := DeliverWatchNotification(ctx, st, nil, watchRes, "lap://opencode/oc-1")
	if err != nil || delivery3 != "queued_mailbox" || msgID3 == "" {
		t.Fatalf("DeliverWatchNotification nil mgr: (%q, %q, %v)", delivery3, msgID3, err)
	}

	// 4. DescribeNotifyChannel across all harness types.
	ch, _ := DescribeNotifyChannel(ctx, st, hosted.SessionURI)
	if ch != "pushed_live" {
		t.Errorf("hosted channel = %q, want pushed_live", ch)
	}
	ch, _ = DescribeNotifyChannel(ctx, st, "lap://codex/thr-123")
	if ch != "codex_queue_resume" {
		t.Errorf("codex channel = %q, want codex_queue_resume", ch)
	}
	ch, _ = DescribeNotifyChannel(ctx, st, claudeURI)
	if ch != "hook_or_mailbox" {
		t.Errorf("claude-code channel = %q, want hook_or_mailbox", ch)
	}

	agyAppURI := "lap://antigravity/agy-app-1"
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       agyAppURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"app"}`,
		UpdatedAt:        time.Now().UnixMilli(),
	})
	ch, note := DescribeNotifyChannel(ctx, st, agyAppURI)
	if ch != "queued_mailbox" || !strings.Contains(note, "cannot be woken externally") {
		t.Errorf("antigravity app channel unexpected: (%q, %q)", ch, note)
	}

	agyCLIURI := "lap://antigravity/agy-cli-1"
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       agyCLIURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"cli"}`,
		UpdatedAt:        time.Now().UnixMilli(),
	})
	ch, note = DescribeNotifyChannel(ctx, st, agyCLIURI)
	if ch != "queued_mailbox" || strings.Contains(note, "cannot be woken externally") {
		t.Errorf("antigravity cli channel unexpected: (%q, %q)", ch, note)
	}

	ch, _ = DescribeNotifyChannel(ctx, st, "lap://opencode/oc-default")
	if ch != "queued_mailbox" {
		t.Errorf("default channel = %q, want queued_mailbox", ch)
	}
}
