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

// AntigravityBackend executes headless turns and session adoption via the official `agy` CLI.
type AntigravityBackend struct {
	Binary string
	Model  string
}

func (a AntigravityBackend) Name() string { return "antigravity" }

func resolveAntigravityBin(override string) string {
	if v := strings.TrimSpace(override); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("LAP_AGY_BIN")); v != "" {
		return v
	}
	if bin, err := exec.LookPath("agy"); err == nil {
		return bin
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		fallback := filepath.Join(home, ".local", "bin", "agy")
		if _, err := os.Stat(fallback); err == nil {
			return fallback
		}
	}
	return "agy"
}

func (a AntigravityBackend) bin() string {
	return resolveAntigravityBin(a.Binary)
}

func (a AntigravityBackend) RunTurn(ctx context.Context, session *store.Session, prompt string, outputSchema map[string]any, _ <-chan string) (*TurnResult, error) {
	args := []string{
		"-p", prompt,
		"--output-format", "json",
	}
	if mode := strings.TrimSpace(os.Getenv("LAP_AGY_MODE")); mode != "" {
		args = append(args, "--mode", mode)
	}
	if os.Getenv("LAP_AGY_SKIP_PERMISSIONS") != "0" {
		args = append(args, "--dangerously-skip-permissions")
	}
	if m := strings.TrimSpace(a.Model); m != "" {
		args = append(args, "--model", m)
	}
	if outputSchema != nil {
		b, err := json.Marshal(outputSchema)
		if err != nil {
			return nil, fmt.Errorf("marshal antigravity json schema: %w", err)
		}
		args = append(args, "--json-schema", string(b))
	}
	if session != nil {
		resumeID := antigravityNativeConversationID(session)
		if resumeID == "" && session.Ownership == "attached" && antigravitySurface(session) == "cli" {
			_, resumeID = ParseSessionURI(session.SessionURI)
		}
		if resumeID != "" {
			args = append(args, "--resume", resumeID)
		}
	}

	cmd := exec.CommandContext(ctx, a.bin(), args...)
	if session != nil && strings.TrimSpace(session.Cwd) != "" {
		cmd.Dir = session.Cwd
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("agy -p failed: %w: %s", err, strings.TrimSpace(stderr.String()))
	}

	raw := strings.TrimSpace(stdout.String())
	res, convID := parseAntigravityJSONOutput(raw, outputSchema != nil)
	if convID != "" && session != nil {
		storeAntigravityNativeConversationID(session, convID)
	}
	return res, nil
}

func parseAntigravityJSONOutput(raw string, hasSchema bool) (*TurnResult, string) {
	res := &TurnResult{
		Status: "completed",
		Output: raw,
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(raw), &payload); err != nil || payload == nil {
		return res, ""
	}

	convID := firstNonEmptyString(payload, "conversation_id", "conversationId", "session_id", "sessionId")
	if text := firstNonEmptyString(payload, "result", "output", "response", "text", "content"); text != "" {
		res.Output = text
	}
	if so, ok := payload["structured_output"]; ok && so != nil {
		res.StructuredOutput = so
		if res.Output == raw {
			if b, err := json.Marshal(so); err == nil {
				res.Output = string(b)
			}
		}
	} else if so, ok := payload["structuredOutput"]; ok && so != nil {
		res.StructuredOutput = so
		if res.Output == raw {
			if b, err := json.Marshal(so); err == nil {
				res.Output = string(b)
			}
		}
	} else if hasSchema && res.Output != "" {
		var parsed any
		if err := json.Unmarshal([]byte(res.Output), &parsed); err == nil {
			res.StructuredOutput = parsed
		}
	}
	if isErr, _ := payload["is_error"].(bool); isErr {
		res.Status = "failed"
	} else if isErr, _ := payload["isError"].(bool); isErr {
		res.Status = "failed"
	}
	return res, convID
}

func firstNonEmptyString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func antigravityNativeConversationID(session *store.Session) string {
	if session == nil || strings.TrimSpace(session.CapabilitiesJSON) == "" {
		return ""
	}
	var caps struct {
		NativeConversationID string `json:"nativeConversationId"`
		NativeSessionID      string `json:"nativeSessionId"`
	}
	if json.Unmarshal([]byte(session.CapabilitiesJSON), &caps) == nil {
		if strings.TrimSpace(caps.NativeConversationID) != "" {
			return strings.TrimSpace(caps.NativeConversationID)
		}
		if strings.TrimSpace(caps.NativeSessionID) != "" {
			return strings.TrimSpace(caps.NativeSessionID)
		}
	}
	return ""
}

func storeAntigravityNativeConversationID(session *store.Session, id string) {
	caps := map[string]any{}
	if session.CapabilitiesJSON != "" {
		_ = json.Unmarshal([]byte(session.CapabilitiesJSON), &caps)
	}
	caps["nativeConversationId"] = id
	if b, err := json.Marshal(caps); err == nil {
		session.CapabilitiesJSON = string(b)
	}
}

func antigravitySurface(session *store.Session) string {
	if session == nil || strings.TrimSpace(session.CapabilitiesJSON) == "" {
		return ""
	}
	var caps struct {
		Surface string `json:"surface"`
	}
	if json.Unmarshal([]byte(session.CapabilitiesJSON), &caps) == nil {
		return strings.ToLower(strings.TrimSpace(caps.Surface))
	}
	return ""
}

// AntigravityAdopt adopts an existing Antigravity CLI conversation via `agy --resume <id> -p <prompt>`.
func AntigravityAdopt(ctx context.Context, req AdoptRequest) (*AdoptResult, error) {
	onConflict, err := NormalizeOnConflict(req.OnConflict)
	if err != nil {
		return nil, err
	}
	_, convID := ParseSessionURI(req.SessionURI)
	if convID == "" {
		return nil, fmt.Errorf("invalid antigravity session URI %q", req.SessionURI)
	}

	mode := "resumed"
	if onConflict == "fork" {
		mode = "forked"
	}

	prompt := strings.TrimSpace(req.Prompt)
	if prompt == "" {
		prompt = "Continue the conversation."
	}

	args := []string{
		"--resume", convID,
		"-p", prompt,
		"--output-format", "json",
	}
	if agyMode := strings.TrimSpace(os.Getenv("LAP_AGY_MODE")); agyMode != "" {
		args = append(args, "--mode", agyMode)
	}
	if os.Getenv("LAP_AGY_SKIP_PERMISSIONS") != "0" {
		args = append(args, "--dangerously-skip-permissions")
	}

	cmd := exec.CommandContext(ctx, resolveAntigravityBin(""), args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("antigravity adopt (%s) failed: %w: %s", mode, err, strings.TrimSpace(stderr.String()))
	}

	raw := strings.TrimSpace(stdout.String())
	parsed, _ := parseAntigravityJSONOutput(raw, false)
	return &AdoptResult{
		SessionURI: req.SessionURI,
		Mode:       mode,
		Output:     parsed.Output,
	}, nil
}
