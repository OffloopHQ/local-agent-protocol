package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// ClaudeBackend executes turns and session adoption via the official Claude Code CLI.
type ClaudeBackend struct {
	Binary string
}

func (c ClaudeBackend) Name() string { return "claude-code" }

func (c ClaudeBackend) bin() string {
	if strings.TrimSpace(c.Binary) != "" {
		return c.Binary
	}
	return "claude"
}

func (c ClaudeBackend) RunTurn(ctx context.Context, session *store.Session, prompt string, outputSchema map[string]any, _ <-chan string) (*TurnResult, error) {
	args := []string{
		"-p",
		"--output-format", "json",
		"--permission-mode", "dontAsk",
		"--exclude-dynamic-system-prompt-sections",
		"--prompt-suggestions=false",
	}
	if outputSchema != nil {
		b, err := json.Marshal(outputSchema)
		if err != nil {
			return nil, fmt.Errorf("marshal claude json schema: %w", err)
		}
		args = append(args, "--json-schema", string(b))
	}
	var resumeID string
	if session != nil {
		resumeID = claudeNativeSessionID(session)
		if resumeID == "" && session.Ownership == "attached" {
			_, resumeID = ParseSessionURI(session.SessionURI)
		}
		if resumeID != "" {
			args = append(args, "--resume", resumeID)
			NotifyNativeSessionBinding(ctx, NativeSessionBinding{
				NativeID:       resumeID,
				NativeURI:      "lap://claude-code/" + resumeID,
				Surface:        "cli",
				TranscriptPath: findClaudeTranscriptForSession(resumeID),
			})
		}
	}
	args = append(args, prompt)

	cmd := exec.CommandContext(ctx, c.bin(), args...)
	cmd.Env = filteredClaudeEnv()
	if session != nil && strings.TrimSpace(session.Cwd) != "" {
		cmd.Dir = session.Cwd
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("claude -p failed: %w: %s", err, strings.TrimSpace(stderr.String()))
	}

	raw := strings.TrimSpace(stdout.String())
	res := &TurnResult{
		Status: "completed",
		Output: raw,
	}

	var payload struct {
		SessionID        string `json:"session_id"`
		Result           string `json:"result"`
		StructuredOutput any    `json:"structured_output"`
		IsError          bool   `json:"is_error"`
	}
	if err := json.Unmarshal([]byte(raw), &payload); err == nil {
		if payload.SessionID != "" {
			tp := findClaudeTranscriptForSession(payload.SessionID)
			if session != nil {
				storeClaudeNativeSessionID(session, payload.SessionID, tp)
			}
			NotifyNativeSessionBinding(ctx, NativeSessionBinding{
				NativeID:       payload.SessionID,
				NativeURI:      "lap://claude-code/" + payload.SessionID,
				Surface:        "cli",
				TranscriptPath: tp,
			})
		}
		if payload.Result != "" {
			res.Output = payload.Result
		}
		if payload.StructuredOutput != nil {
			res.StructuredOutput = payload.StructuredOutput
			if res.Output == raw {
				if b, err := json.Marshal(payload.StructuredOutput); err == nil {
					res.Output = string(b)
				}
			}
		} else if outputSchema != nil && res.Output != "" {
			var parsed any
			if err := json.Unmarshal([]byte(res.Output), &parsed); err == nil {
				res.StructuredOutput = parsed
			}
		}
		if payload.IsError {
			res.Status = "failed"
		}
	}
	return res, nil
}

// filteredClaudeEnv strips stray ANTHROPIC_API_KEY from the subprocess environment
// by default so Claude Pro/Max subscription users are not accidentally billed via
// pay-as-you-go API Console unless LAP_ALLOW_ANTHROPIC_API_KEY=1 is explicitly set.
func filteredClaudeEnv() []string {
	env := os.Environ()
	if os.Getenv("LAP_ALLOW_ANTHROPIC_API_KEY") == "1" {
		return env
	}
	out := make([]string, 0, len(env))
	for _, kv := range env {
		if strings.HasPrefix(kv, "ANTHROPIC_API_KEY=") {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func resolveClaudeHomeDir() string {
	if v := strings.TrimSpace(os.Getenv("LAP_CLAUDE_HOME")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); v != "" {
		return v
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ""
	}
	return filepath.Join(home, ".claude")
}

func findClaudeTranscriptForSession(sessionID string) string {
	sessionID = strings.TrimSpace(sessionID)
	home := resolveClaudeHomeDir()
	if home == "" || sessionID == "" {
		return ""
	}
	matches, _ := filepath.Glob(filepath.Join(home, "projects", "*", sessionID+".jsonl"))
	for _, p := range matches {
		if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
			return p
		}
	}
	return ""
}

func claudeNativeSessionID(session *store.Session) string {
	if session == nil || strings.TrimSpace(session.CapabilitiesJSON) == "" {
		return ""
	}
	var caps struct {
		NativeSessionID      string `json:"nativeSessionId"`
		NativeConversationID string `json:"nativeConversationId"`
	}
	if json.Unmarshal([]byte(session.CapabilitiesJSON), &caps) == nil {
		if strings.TrimSpace(caps.NativeSessionID) != "" {
			return strings.TrimSpace(caps.NativeSessionID)
		}
		if strings.TrimSpace(caps.NativeConversationID) != "" {
			return strings.TrimSpace(caps.NativeConversationID)
		}
	}
	return ""
}

func storeClaudeNativeSessionID(session *store.Session, id, transcriptPath string) {
	caps := map[string]any{}
	if session.CapabilitiesJSON != "" {
		_ = json.Unmarshal([]byte(session.CapabilitiesJSON), &caps)
	}
	caps["nativeSessionId"] = id
	caps["nativeSessionUri"] = "lap://claude-code/" + id
	if strings.TrimSpace(transcriptPath) != "" {
		caps["transcriptPath"] = strings.TrimSpace(transcriptPath)
	}
	if b, err := json.Marshal(caps); err == nil {
		session.CapabilitiesJSON = string(b)
	}
}

// ClaudeAdopt adopts an existing Claude Code or Desktop Code session.
func ClaudeAdopt(ctx context.Context, req AdoptRequest) (*AdoptResult, error) {
	onConflict, err := NormalizeOnConflict(req.OnConflict)
	if err != nil {
		return nil, err
	}
	_, sessionID := ParseSessionURI(req.SessionURI)
	if sessionID == "" {
		return nil, fmt.Errorf("invalid claude-code session URI %q", req.SessionURI)
	}

	var args []string
	mode := "resumed"
	headless := false
	switch {
	case req.Desktop:
		mode = "desktop"
		args = []string{"--desktop", "--resume", sessionID}
	case req.Background:
		mode = "background"
		args = []string{"--bg", "--resume", sessionID}
		if strings.TrimSpace(req.Prompt) != "" {
			args = append(args, req.Prompt)
		}
	case onConflict == "fork":
		mode = "forked"
		headless = true
		args = []string{
			"-p",
			"--output-format", "json",
			"--permission-mode", "dontAsk",
			"--exclude-dynamic-system-prompt-sections",
			"--prompt-suggestions=false",
			"--resume", sessionID,
			"--fork-session",
		}
		if strings.TrimSpace(req.Prompt) != "" {
			args = append(args, req.Prompt)
		}
	default:
		headless = true
		args = []string{
			"-p",
			"--output-format", "json",
			"--permission-mode", "dontAsk",
			"--exclude-dynamic-system-prompt-sections",
			"--prompt-suggestions=false",
			"--resume", sessionID,
		}
		if strings.TrimSpace(req.Prompt) != "" {
			args = append(args, req.Prompt)
		}
	}

	cmd := exec.CommandContext(ctx, "claude", args...)
	cmd.Env = filteredClaudeEnv()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("claude adopt (%s) failed: %w: %s", mode, err, strings.TrimSpace(stderr.String()))
	}
	output := strings.TrimSpace(stdout.String())
	if headless && output != "" {
		var payload struct {
			Result string `json:"result"`
		}
		if json.Unmarshal([]byte(output), &payload) == nil && payload.Result != "" {
			output = payload.Result
		}
	}
	return &AdoptResult{
		SessionURI: req.SessionURI,
		Mode:       mode,
		Output:     output,
	}, nil
}
