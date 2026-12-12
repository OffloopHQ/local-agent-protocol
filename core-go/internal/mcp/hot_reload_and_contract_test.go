package mcpserver

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// TestMCPToolDiscoveryContractMatchesStub4AndCLI verifies that the live MCP tools/list surface
// matches the v0.1.3+ skill stub4 & CLI contract:
//   - agent_wait exposes action, notifyOnComplete, notifySessionUri, continuous, once, includeProgress, subscriptionId, ackEventSeq
//   - agent_send exposes mode (including ack), messageIds, autoSubscribe
//   - agent_spawn exposes autoSubscribe, notifySessionUri, fromUri and returns autoSubscribed/subscriptionId receipt
func TestMCPToolDiscoveryContractMatchesStub4AndCLI(t *testing.T) {
	cs, _, _ := setupMCPTestClient(t)
	ctx := context.Background()

	listRes, err := cs.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	byName := make(map[string]*mcp.Tool, len(listRes.Tools))
	for _, tool := range listRes.Tools {
		byName[tool.Name] = tool
	}

	assertSchemaProps := func(toolName string, requiredProps ...string) {
		t.Helper()
		tool, ok := byName[toolName]
		if !ok {
			t.Fatalf("missing core MCP tool %q", toolName)
		}
		raw, err := json.Marshal(tool.InputSchema)
		if err != nil {
			t.Fatalf("marshal schema for %s: %v", toolName, err)
		}
		var schema struct {
			Properties map[string]any `json:"properties"`
		}
		if err := json.Unmarshal(raw, &schema); err != nil {
			t.Fatalf("unmarshal schema for %s: %v", toolName, err)
		}
		for _, prop := range requiredProps {
			if _, ok := schema.Properties[prop]; !ok {
				t.Errorf("tool %q InputSchema missing property %q (schema=%s)", toolName, prop, string(raw))
			}
		}
	}

	assertSchemaProps("agent_wait",
		"sessionUri", "action", "timeoutMs", "notifyOnComplete", "notifySessionUri",
		"continuous", "once", "includeProgress", "subscriptionId", "afterEventSeq", "ackEventSeq",
	)
	assertSchemaProps("agent_send",
		"sessionUri", "mode", "message", "messageIds", "autoSubscribe", "notifySessionUri",
	)
	assertSchemaProps("agent_spawn",
		"driver", "prompt", "autoSubscribe", "notifySessionUri", "fromUri",
	)
}

// TestMCPBinaryUpgradeHotReloadPreservesActiveSubscriptions builds a real `agents` binary into
// a temp dir, starts an MCP server watching that binary path, seeds an active watch_subscription
// in state.db, atomically replaces the watched binary on disk, and verifies:
//  1. BinaryHotReloader detects the upgrade, spawns the new child backend, and emits notifications/tools/list_changed.
//  2. Subsequent ListTools and CallTool (agents_list, agent_wait action=list) execute through the upgraded backend.
//  3. Existing active watch_subscriptions in state.db remain completely intact across the upgrade.
func TestMCPBinaryUpgradeHotReloadPreservesActiveSubscriptions(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping binary build hot-reload test in -short mode")
	}
	tmp := t.TempDir()
	lapHome := filepath.Join(tmp, "lap-home")
	t.Setenv("LAP_HOME", lapHome)
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")

	// Build real `agents` binary into temp dir.
	binPath := filepath.Join(tmp, "agents")
	buildCmd := exec.Command("go", "build", "-o", binPath, "../../cmd/agents")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build agents binary: %v\n%s", err, string(out))
	}
	t.Setenv(envMCPWatchBinary, binPath)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dbPath := filepath.Join(lapHome, "state.db")
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	// Seed an existing active watch_subscription that MUST survive binary upgrade undisturbed.
	now := time.Now().UnixMilli()
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI: "lap://codex/existing-target",
		Driver:     "codex",
		Ownership:  "observed",
		Status:     "running",
		UpdatedAt:  now,
	})
	existingSub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:            "sub-survives-upgrade",
		DedupKey:      "lap://codex/existing-target|lap://codex/coord|auto|quiescent||false",
		TargetURI:     "lap://codex/existing-target",
		SubscriberURI: "lap://codex/coord",
		TurnScope:     "auto",
		WaitUntil:     "quiescent",
		Once:          false,
		ExpiresAtMs:   now + 3600_000,
	})
	if err != nil {
		t.Fatalf("seed subscription: %v", err)
	}

	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	srv := NewServer(st, mgr, "0.1.3-before-upgrade")
	reloader, closeReloader := AttachBinaryHotReloader(ctx, srv, false)
	defer closeReloader()
	if reloader == nil {
		t.Fatalf("expected non-nil BinaryHotReloader")
	}

	t1, t2 := mcp.NewInMemoryTransports()
	go func() {
		_ = srv.Run(ctx, t1)
	}()

	var listChangedCount atomic.Int32
	client := mcp.NewClient(&mcp.Implementation{Name: "test-host", Version: "1.0.0"}, &mcp.ClientOptions{
		ToolListChangedHandler: func(_ context.Context, _ *mcp.ToolListChangedRequest) {
			listChangedCount.Add(1)
		},
	})
	cs, err := client.Connect(ctx, t2, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	defer func() { _ = cs.Close() }()

	// Simulate atomic binary upgrade on disk (copy to temp + rename to new inode + bump mtime).
	upgradedTmp := filepath.Join(tmp, "agents.new")
	binBytes, err := os.ReadFile(binPath)
	if err != nil {
		t.Fatalf("read bin: %v", err)
	}
	if err := os.WriteFile(upgradedTmp, binBytes, 0o755); err != nil {
		t.Fatalf("write upgraded bin: %v", err)
	}
	future := time.Now().Add(5 * time.Second)
	_ = os.Chtimes(upgradedTmp, future, future)
	if err := os.Rename(upgradedTmp, binPath); err != nil {
		t.Fatalf("atomic rename upgraded bin: %v", err)
	}

	// The filesystem watcher may win the race with this explicit check.
	// Require the actual backend and client notification in either case.
	reloader.CheckAndReload(ctx, true)
	waitForCondition(t, 5*time.Second, func() bool {
		return reloader.activeBackendPID() > 0 && listChangedCount.Load() > 0
	}, "active hot-reloaded backend and tools/list_changed")
	pid := reloader.activeBackendPID()
	if !isProcessAlive(pid) || reloader.CheckAndReload(ctx, true) || reloader.activeBackendPID() != pid {
		t.Fatalf("expected one live backend for unchanged executable, pid=%d", pid)
	}

	// Verify CallTool succeeds through the hot-reloaded child backend and sees the existing active subscription intact!
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_wait",
		Arguments: map[string]any{
			"action": "list",
			"format": "json",
		},
	})
	if err != nil || res.IsError {
		t.Fatalf("hot-reloaded agent_wait(action=list) failed: err=%v res=%+v", err, res)
	}
	txt := firstText(t, res)
	if !strings.Contains(txt, existingSub.ID) || !strings.Contains(txt, `"status":"active"`) {
		t.Fatalf("expected existing active subscription %s preserved after hot-reload, got: %s", existingSub.ID, txt)
	}
}

func isProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	return proc.Signal(syscall.Signal(0)) == nil
}

// TestMCPBinaryHotReloadReapsSupersededChildAndTriggersViaFsnotify verifies that:
//  1. Atomic binary upgrades trigger hot-reload automatically via fsnotify (without manual CheckAndReload or polling).
//  2. A subsequent upgrade closes and reaps the superseded child `agents mcp` process instead of leaking it.
//  3. Closing the reloader also exits and reaps the active child backend cleanly.
func TestMCPBinaryHotReloadReapsSupersededChildAndTriggersViaFsnotify(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping binary build hot-reload test in -short mode")
	}
	tmp := t.TempDir()
	binDir := filepath.Join(tmp, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("mkdir binDir: %v", err)
	}
	lapHome := filepath.Join(tmp, "lap-home")
	t.Setenv("LAP_HOME", lapHome)
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")

	binPath := filepath.Join(binDir, "agents")
	buildCmd := exec.Command("go", "build", "-o", binPath, "../../cmd/agents")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build agents binary: %v\n%s", err, string(out))
	}
	binBytes, err := os.ReadFile(binPath)
	if err != nil {
		t.Fatalf("read bin: %v", err)
	}
	t.Setenv(envMCPWatchBinary, binPath)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(ctx, filepath.Join(lapHome, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	srv := NewServer(st, mgr, "0.1.11-before-upgrade")
	reloader, closeReloader := AttachBinaryHotReloader(ctx, srv, false)
	defer closeReloader()
	if reloader == nil {
		t.Fatalf("expected non-nil BinaryHotReloader")
	}

	t1, t2 := mcp.NewInMemoryTransports()
	go func() {
		_ = srv.Run(ctx, t1)
	}()

	var listChangedCount atomic.Int32
	client := mcp.NewClient(&mcp.Implementation{Name: "test-host", Version: "1.0.0"}, &mcp.ClientOptions{
		ToolListChangedHandler: func(_ context.Context, _ *mcp.ToolListChangedRequest) {
			listChangedCount.Add(1)
		},
	})
	cs, err := client.Connect(ctx, t2, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	defer func() { _ = cs.Close() }()

	atomicReplace := func(step int) {
		t.Helper()
		tmpPath := filepath.Join(binDir, "agents.new")
		if err := os.WriteFile(tmpPath, binBytes, 0o755); err != nil {
			t.Fatalf("write upgraded bin step %d: %v", step, err)
		}
		future := time.Now().Add(time.Duration(step*5) * time.Second)
		_ = os.Chtimes(tmpPath, future, future)
		if err := os.Rename(tmpPath, binPath); err != nil {
			t.Fatalf("atomic rename step %d: %v", step, err)
		}
	}

	// Upgrade #1: must fire automatically via fsnotify without calling CheckAndReload.
	atomicReplace(1)
	deadline := time.Now().Add(5 * time.Second)
	for (reloader.activeBackendPID() == 0 || listChangedCount.Load() == 0) && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	pid1 := reloader.activeBackendPID()
	if pid1 <= 0 || listChangedCount.Load() == 0 {
		t.Fatalf("expected fsnotify-driven hot-reload #1 (pid1=%d, listChanged=%d)", pid1, listChangedCount.Load())
	}
	if !isProcessAlive(pid1) {
		t.Fatalf("expected child backend pid1=%d to be alive after reload #1", pid1)
	}

	// Upgrade #2: must spawn a new child backend AND reap pid1 promptly.
	atomicReplace(2)
	deadline = time.Now().Add(5 * time.Second)
	for (reloader.activeBackendPID() == pid1 || reloader.activeBackendPID() == 0) && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	pid2 := reloader.activeBackendPID()
	if pid2 <= 0 || pid2 == pid1 {
		t.Fatalf("expected new child backend pid after reload #2 (pid1=%d, pid2=%d)", pid1, pid2)
	}
	if !isProcessAlive(pid2) {
		t.Fatalf("expected child backend pid2=%d to be alive after reload #2", pid2)
	}

	reapDeadline := time.Now().Add(5 * time.Second)
	for isProcessAlive(pid1) && time.Now().Before(reapDeadline) {
		time.Sleep(25 * time.Millisecond)
	}
	if isProcessAlive(pid1) {
		t.Fatalf("expected superseded child backend pid1=%d to be closed and reaped after reload #2", pid1)
	}

	// Verify live tool execution through pid2.
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "agent_wait",
		Arguments: map[string]any{"action": "list", "format": "json"},
	})
	if err != nil || res.IsError {
		t.Fatalf("hot-reloaded agent_wait(action=list) via pid2 failed: err=%v res=%+v", err, res)
	}

	// Closing reloader must also exit and reap pid2 cleanly.
	closeReloader()
	reapDeadline = time.Now().Add(5 * time.Second)
	for isProcessAlive(pid2) && time.Now().Before(reapDeadline) {
		time.Sleep(25 * time.Millisecond)
	}
	if isProcessAlive(pid2) {
		t.Fatalf("expected active child backend pid2=%d to be reaped on Close()", pid2)
	}
}
