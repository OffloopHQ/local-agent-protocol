package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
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
//  1. Explicit host environment variables (LAP_CALLER_SESSION_URI, ANTIGRAVITY_CONVERSATION_ID, CLAUDE_SESSION_ID, CODEX_THREAD_ID).
//  2. Client driver hint from MCP initialize clientInfo (or parent process name).
//  3. Tail tool-call fingerprint match across active/recent JSONL transcripts of that driver
//     (works even on multiplexed hosts like Codex Desktop app-server and Antigravity language_server!).
//  4. Single active session fallback for 1:1 per-session MCP processes (e.g. Claude Code / CLI).
//
// If zero or multiple ambiguous candidates remain, returns an explicit error instead of guessing.
func InferCallerSessionURI(ctx context.Context, req *mcp.CallToolRequest, st *store.Store, rawTargetArg, canonicalTargetURI string) (string, error) {
	// 1. Direct environment variables (instant, deterministic).
	if v := strings.TrimSpace(os.Getenv("LAP_CALLER_SESSION_URI")); v != "" {
		if sess, err := st.GetSession(ctx, v); err == nil && sess != nil {
			return sess.SessionURI, nil
		}
		return v, nil
	}
	if v := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID")); v != "" {
		uri := "lap://antigravity/" + v
		if uri != canonicalTargetURI {
			return uri, nil
		}
	}
	if v := strings.TrimSpace(os.Getenv("CLAUDE_SESSION_ID")); v != "" {
		uri := "lap://claude-code/" + v
		if uri != canonicalTargetURI {
			return uri, nil
		}
	}
	if v := strings.TrimSpace(os.Getenv("CODEX_THREAD_ID")); v != "" {
		uri := "lap://codex/" + v
		if uri != canonicalTargetURI {
			return uri, nil
		}
	}

	// 2. Determine calling harness driver from MCP clientInfo (with parent process fallback).
	driverHint := inferDriverHint(req)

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

	// Exclude the watched target itself.
	filtered := make([]store.Session, 0, len(candidates))
	for _, c := range candidates {
		if c.SessionURI == canonicalTargetURI {
			continue
		}
		filtered = append(filtered, c)
	}

	// 3. Layer A: Tail JSONL tool-call fingerprint match (handles Codex Desktop & Antigravity multiplexing).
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

	if len(filtered) > 0 && len(tokens) > 0 {
		for attempt := 0; attempt < 2; attempt++ {
			var matched []string
			for _, c := range filtered {
				rawPath := extractRawTranscriptPath(c.CapabilitiesJSON)
				if rawPath == "" {
					continue
				}
				if tailMatchesAgentWaitCall(rawPath, tokens) {
					matched = append(matched, c.SessionURI)
				}
			}
			if len(matched) == 1 {
				return matched[0], nil
			}
			if len(matched) > 1 {
				return "", fmt.Errorf("ambiguous calling session (%d active sessions simultaneously called agent_wait for %s: %s)", len(matched), rawTargetArg, strings.Join(matched, ", "))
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

func inferDriverHint(req *mcp.CallToolRequest) string {
	if req != nil && req.Session != nil {
		if ip := req.Session.InitializeParams(); ip != nil && ip.ClientInfo != nil {
			name := strings.ToLower(strings.TrimSpace(ip.ClientInfo.Name))
			switch {
			case strings.Contains(name, "codex"):
				return "codex"
			case strings.Contains(name, "claude"):
				return "claude-code"
			case strings.Contains(name, "antigravity"), strings.Contains(name, "agy"), strings.Contains(name, "gemini"):
				return "antigravity"
			case strings.Contains(name, "opencode"):
				return "opencode"
			}
		}
	}
	// Fallback: inspect parent process name.
	out, err := exec.Command("ps", "-p", fmt.Sprintf("%d", os.Getppid()), "-o", "comm=").Output()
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

func tailMatchesAgentWaitCall(filePath string, targetTokens []string) bool {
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
	if !strings.Contains(tail, "agent_wait") {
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

// startBackgroundWatcher launches a detached `agents __internal watch-session` subprocess when
// running from the compiled `agents` binary (so the watcher survives MCP server restarts),
// falling back to an in-process goroutine in `go test` binaries or if subprocess launch fails.
func startBackgroundWatcher(st *store.Store, mgr *runtime.Manager, targetURI, recipientURI string) {
	if exe, err := os.Executable(); err == nil && exe != "" && !strings.HasSuffix(exe, ".test") {
		cmd := exec.Command(exe, "__internal", "watch-session",
			"--target", targetURI,
			"--notify", recipientURI,
			"--timeout", "2h",
		)
		cmd.Env = os.Environ()
		if cmd.Start() == nil {
			go func() { _ = cmd.Wait() }()
			return
		}
	}

	go func() {
		bgCtx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
		defer cancel()
		res, err := engine.WaitForCompletion(bgCtx, st, mgr, engine.WatchOptions{
			SessionURI:      targetURI,
			Timeout:         2 * time.Hour,
			PollInterval:    100 * time.Millisecond,
			RefreshInterval: 250 * time.Millisecond,
		})
		if err != nil || res == nil || res.TimedOut {
			return
		}
		_, _, _ = engine.DeliverWatchNotification(bgCtx, st, mgr, res, recipientURI)
	}()
}
