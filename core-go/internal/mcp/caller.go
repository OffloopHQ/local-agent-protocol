package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/engine"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// InferCallerSessionURI automatically identifies the calling agent's canonical session URI
// without requiring the caller to pass notifySessionUri explicitly:
//  1. Explicit host environment variables (LAP_CALLER_SESSION_URI, ANTIGRAVITY_CONVERSATION_ID, CLAUDE_SESSION_ID, CODEX_THREAD_ID, OPENCODE_SESSION_ID).
//  2. Client driver hint from MCP initialize clientInfo (or parent process name).
//  3. Tail tool-call fingerprint match across active/recent JSONL transcripts of that driver
//     (works even on multiplexed hosts like Codex Desktop app-server and Antigravity language_server!).
//  4. Single active session fallback for 1:1 per-session MCP processes (e.g. Claude Code / CLI).
//
// If zero or multiple ambiguous candidates remain, returns an explicit error instead of guessing.
func InferCallerSessionURI(ctx context.Context, req *mcp.CallToolRequest, st *store.Store, rawTargetArg, canonicalTargetURI string) (string, error) {
	_, targetID := runtime.ParseSessionURI(canonicalTargetURI)
	tokens := make([]string, 0, 3)
	if t := strings.TrimSpace(rawTargetArg); t != "" {
		tokens = append(tokens, t)
	}
	if targetID != "" && targetID != rawTargetArg {
		tokens = append(tokens, targetID)
	}
	if canonicalTargetURI != "" && canonicalTargetURI != rawTargetArg {
		tokens = append(tokens, canonicalTargetURI)
	}
	return InferCallerSessionURIForTool(ctx, req, st, "agent_wait", tokens, canonicalTargetURI)
}

// InferCallerSessionURIForTool generalizes caller session auto-detection across agent_wait,
// agent_spawn, and agent_send(mode="turn").
func InferCallerSessionURIForTool(ctx context.Context, req *mcp.CallToolRequest, st *store.Store, toolName string, matchTokens []string, canonicalTargetURI string) (string, error) {
	// 1. Direct environment variables (instant, deterministic).
	// When served through the shared UDS MCP broker, read the shim's forwarded callerEnv first.
	getenv := callerEnvLookupFromContext(ctx)
	if v := engine.InferCallerSessionURIFromEnvLookup(ctx, st, canonicalTargetURI, getenv); v != "" {
		return v, nil
	}

	// 1.5. Direct Claude session descriptor match via parent PID (~/.claude/sessions/<ppid>.json).
	if ppid := callerPPIDFromContext(ctx); ppid > 1 {
		if uri := inferClaudeSessionURIFromPID(ppid); uri != "" && uri != canonicalTargetURI {
			return uri, nil
		}
	}

	// 2. Determine calling harness driver from MCP clientInfo (with parent process fallback).
	driverHint := inferDriverHint(ctx, req)

	// Refresh recent metadata quickly so newly-created caller sessions are visible.
	syncCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	_, _ = indexer.SyncAll(syncCtx, st, indexer.SyncOptions{MaxFilesPerDriver: 5})
	cancel()

	sinceMs := time.Now().Add(-15 * time.Minute).UnixMilli()
	candidates, _, _, err := st.ListSessionsFiltered(ctx, store.SessionFilter{
		IncludeAll:       true,
		IncludeSubagents: true,
		PinActiveFirst:   true,
		Driver:           driverHint,
		UpdatedAfterMs:   sinceMs,
		Limit:            12,
	})
	if err != nil {
		return "", fmt.Errorf("query caller candidates: %w", err)
	}

	// Exclude the watched/delegated target and any of its coalesced identity aliases.
	_, targetAliases := st.SessionIdentityAliases(ctx, canonicalTargetURI)
	isTargetAlias := func(uri string) bool {
		if uri == canonicalTargetURI {
			return true
		}
		for _, a := range targetAliases {
			if uri == a {
				return true
			}
		}
		return false
	}
	filtered := make([]store.Session, 0, len(candidates))
	for _, c := range candidates {
		if isTargetAlias(c.SessionURI) {
			continue
		}
		filtered = append(filtered, c)
	}

	// 3. Layer A: Tail JSONL tool-call fingerprint match (handles Codex Desktop & Antigravity multiplexing).
	tokens := make([]string, 0, len(matchTokens))
	for _, tok := range matchTokens {
		if t := strings.TrimSpace(tok); t != "" {
			tokens = append(tokens, t)
		}
	}
	if strings.TrimSpace(toolName) == "" {
		toolName = "agent_wait"
	}

	if len(filtered) > 0 && len(tokens) > 0 {
		for attempt := 0; attempt < 2; attempt++ {
			var matched []string
			for _, c := range filtered {
				rawPath := extractRawTranscriptPath(c.CapabilitiesJSON)
				if rawPath == "" {
					continue
				}
				if tailMatchesToolCall(rawPath, toolName, tokens) {
					matched = append(matched, c.SessionURI)
				}
			}
			if len(matched) == 1 {
				return matched[0], nil
			}
			if len(matched) > 1 {
				return "", fmt.Errorf("ambiguous calling session (%d active sessions simultaneously called %s: %s)", len(matched), toolName, strings.Join(matched, ", "))
			}
			if attempt == 0 {
				time.Sleep(80 * time.Millisecond)
			}
		}
	}

	// 4. Layer B: Single active running session fallback for 1:1 per-session MCP processes.
	cwd, _ := os.Getwd()
	var runningAll, runningCwd []string
	for _, c := range filtered {
		if c.Status == "running" || c.Status == "starting" {
			runningAll = append(runningAll, c.SessionURI)
			if cwd != "" && c.Cwd == cwd {
				runningCwd = append(runningCwd, c.SessionURI)
			}
		}
	}
	if len(runningCwd) == 1 {
		return runningCwd[0], nil
	}
	if len(runningAll) == 1 {
		return runningAll[0], nil
	}

	if len(runningAll) > 1 {
		return "", fmt.Errorf("could not uniquely infer calling session (%d active %s sessions: %s)", len(runningAll), driverHint, strings.Join(runningAll[:minInt(4, len(runningAll))], ", "))
	}
	return "", fmt.Errorf("could not infer calling session automatically (driverHint=%q, activeCandidates=0)", driverHint)
}

// resolveDelegationCaller resolves the originating caller session URI for auto-subscribe on
// agent_spawn and agent_send(mode="turn"):
//   notifySessionUri > non-synthetic fromUri > InferCallerSessionURIForTool.
func resolveDelegationCaller(
	ctx context.Context,
	req *mcp.CallToolRequest,
	st *store.Store,
	toolName string,
	explicitNotifyURI string,
	fromURI string,
	matchTokens []string,
	canonicalTargetURI string,
) (callerURI string, skipReason string) {
	if explicit := strings.TrimSpace(explicitNotifyURI); explicit != "" && !engine.IsSyntheticCallerURI(explicit) {
		if canonical, _ := st.SessionIdentityAliases(ctx, explicit); canonical != "" {
			return canonical, ""
		}
		return explicit, ""
	}
	if from := strings.TrimSpace(fromURI); from != "" && !engine.IsSyntheticCallerURI(from) {
		if canonical, _ := st.SessionIdentityAliases(ctx, from); canonical != "" {
			return canonical, ""
		}
		return from, ""
	}
	inferred, err := InferCallerSessionURIForTool(ctx, req, st, toolName, matchTokens, canonicalTargetURI)
	if err == nil && strings.TrimSpace(inferred) != "" {
		return strings.TrimSpace(inferred), ""
	}
	if err != nil {
		return "", fmt.Sprintf("caller session could not be inferred (%v); pass notifySessionUri/fromUri or set LAP_CALLER_SESSION_URI", err)
	}
	return "", "caller session could not be inferred; pass notifySessionUri/fromUri or set LAP_CALLER_SESSION_URI"
}

func inferDriverHint(ctx context.Context, req *mcp.CallToolRequest) string {
	if req != nil && req.Session != nil {
		if ip := req.Session.InitializeParams(); ip != nil && ip.ClientInfo != nil {
			name := strings.ToLower(strings.TrimSpace(ip.ClientInfo.Name))
			switch {
			case strings.Contains(name, "codex"):
				return "codex"
			case strings.Contains(name, "claude"):
				return "claude-code"
			case strings.Contains(name, "antigravity"), strings.Contains(name, "agy"):
				return "antigravity"
			case strings.Contains(name, "gemini-cli"), name == "gemini":
				return "gemini-cli"
			case strings.Contains(name, "gemini"):
				return "antigravity"
			case strings.Contains(name, "opencode"):
				return "opencode"
			case strings.Contains(name, "deepseek"), name == "dsh", strings.HasPrefix(name, "dsh-"):
				return "deepseek-harness"
			}
		}
	}
	// Fallback: inspect parent process name (preferring the shim's forwarded PPID when proxied).
	ppid := callerPPIDFromContext(ctx)
	if ppid <= 0 {
		ppid = os.Getppid()
	}
	out, err := exec.Command("ps", "-p", fmt.Sprintf("%d", ppid), "-o", "comm=").Output()
	if err == nil {
		comm := strings.ToLower(strings.TrimSpace(string(out)))
		switch {
		case strings.Contains(comm, "codex"):
			return "codex"
		case strings.Contains(comm, "claude"):
			return "claude-code"
		case strings.Contains(comm, "language_server"), strings.Contains(comm, "antigravity"), strings.Contains(comm, "agy"):
			return "antigravity"
		case strings.Contains(comm, "opencode"):
			return "opencode"
		case strings.Contains(comm, "deepseek"), comm == "dsh", strings.HasSuffix(comm, "/dsh"):
			return "deepseek-harness"
		}
	}
	return ""
}

func extractRawTranscriptPath(capsJSON string) string {
	if capsJSON == "" || capsJSON == "{}" {
		return ""
	}
	var caps struct {
		RolloutPath    string `json:"rolloutPath"`
		TranscriptPath string `json:"transcriptPath"`
		RawFile        string `json:"rawFile"`
	}
	if json.Unmarshal([]byte(capsJSON), &caps) != nil {
		return ""
	}
	for _, p := range []string{caps.RolloutPath, caps.TranscriptPath, caps.RawFile} {
		if strings.TrimSpace(p) != "" {
			return strings.TrimSpace(p)
		}
	}
	return ""
}

func tailMatchesToolCall(filePath, toolName string, targetTokens []string) bool {
	f, err := os.Open(filePath)
	if err != nil {
		return false
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || fi.IsDir() || fi.Size() == 0 {
		return false
	}
	// Ignore files untouched for > 2 minutes.
	if time.Since(fi.ModTime()) > 2*time.Minute {
		return false
	}
	const tailSize int64 = 32768
	start := int64(0)
	if fi.Size() > tailSize {
		start = fi.Size() - tailSize
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return false
	}
	buf, err := io.ReadAll(f)
	if err != nil || len(buf) == 0 {
		return false
	}
	tail := string(buf)
	if !strings.Contains(tail, toolName) {
		return false
	}
	for _, tok := range targetTokens {
		if tok != "" && strings.Contains(tail, tok) {
			return true
		}
	}
	return false
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// inferClaudeSessionURIFromPID resolves a live Claude Code / Claude Desktop Code Tab session URI
// in O(1) from its public ~/.claude/sessions/<pid>.json descriptor (strictly regular .json only).
func inferClaudeSessionURIFromPID(ppid int) string {
	if ppid <= 1 {
		return ""
	}
	claudeHome := indexer.ClaudeHome()
	if claudeHome == "" {
		return ""
	}
	descPath := filepath.Join(claudeHome, "sessions", fmt.Sprintf("%d.json", ppid))
	fi, err := os.Lstat(descPath)
	if err != nil || !fi.Mode().IsRegular() {
		return ""
	}
	data, err := os.ReadFile(descPath)
	if err != nil || len(data) == 0 {
		return ""
	}
	var desc struct {
		PID       int    `json:"pid"`
		SessionID string `json:"sessionId"`
	}
	if json.Unmarshal(data, &desc) != nil {
		return ""
	}
	sid := strings.TrimSpace(desc.SessionID)
	if sid == "" || (desc.PID > 0 && desc.PID != ppid) {
		return ""
	}
	return "lap://claude-code/" + sid
}

// startBackgroundSubscriptionWorker launches a detached `agents __internal watch-session --sub <id>`
// subprocess when running from the compiled `agents` binary (so the watcher survives MCP server restarts),
// falling back to an in-process goroutine in `go test` binaries or if subprocess launch fails.
func startBackgroundSubscriptionWorker(st *store.Store, mgr *runtime.Manager, subID string) {
	if strings.TrimSpace(subID) == "" {
		return
	}
	if exe, err := os.Executable(); err == nil && exe != "" && !strings.HasSuffix(exe, ".test") {
		cmd := exec.Command(exe, "__internal", "watch-session", "--sub", subID)
		cmd.Env = os.Environ()
		if cmd.Start() == nil {
			go func() { _ = cmd.Wait() }()
			return
		}
	}

	go func() {
		bgCtx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
		defer cancel()
		_ = engine.RunSubscriptionWorker(bgCtx, st, mgr, subID)
	}()
}
