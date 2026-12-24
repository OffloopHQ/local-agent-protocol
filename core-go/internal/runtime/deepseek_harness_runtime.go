package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// ResolveDeepSeekHarnessBinary resolves the DeepSeek Harness CLI (`dsh`) binary path,
// checking $LAP_DSH_BIN, PATH, and macOS DeepSeek Harness.app bundle fallbacks.
func ResolveDeepSeekHarnessBinary() string {
	bin, _ := ResolveDeepSeekHarnessBinaryDetail()
	return bin
}

// ResolveDeepSeekHarnessBinaryDetail returns the resolved `dsh` binary path and discovery source
// ("env" | "path" | "desktop_bundle" | "local_bin").
func ResolveDeepSeekHarnessBinaryDetail() (string, string) {
	if v := strings.TrimSpace(os.Getenv("LAP_DSH_BIN")); v != "" {
		if fi, err := os.Stat(v); err == nil && !fi.IsDir() {
			return v, "env"
		}
		return v, "env"
	}
	if bin, err := exec.LookPath("dsh"); err == nil && strings.TrimSpace(bin) != "" {
		return bin, "path"
	}
	if strings.TrimSpace(os.Getenv("LAP_HOME")) != "" {
		return "", ""
	}
	if goruntime.GOOS == "darwin" && os.Getenv("LAP_DSH_SKIP_APP_BUNDLE") != "1" {
		home, _ := os.UserHomeDir()
		candidates := []string{
			"/Applications/DeepSeek Harness.app/Contents/Resources/runtime/cli/bin/dsh",
		}
		if home != "" {
			candidates = append(candidates, filepath.Join(home, "Applications", "DeepSeek Harness.app", "Contents", "Resources", "runtime", "cli", "bin", "dsh"))
		}
		for _, c := range candidates {
			if fi, err := os.Stat(c); err == nil && !fi.IsDir() {
				return c, "desktop_bundle"
			}
		}
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidates := []string{
			filepath.Join(home, ".local", "bin", "dsh"),
		}
		if os.Getenv("LAP_DSH_SKIP_APP_BUNDLE") != "1" {
			candidates = append(candidates, "/usr/local/bin/dsh")
		}
		for _, c := range candidates {
			if fi, err := os.Stat(c); err == nil && !fi.IsDir() {
				return c, "local_bin"
			}
		}
	}
	return "", ""
}

// DeepSeekHarnessBackend executes turns via `dsh --profile headless --json`.
type DeepSeekHarnessBackend struct {
	Binary         string
	Model          string
	PermissionMode string
	ApprovalPolicy string
}

func (d DeepSeekHarnessBackend) Name() string { return "deepseek-harness" }

func (d DeepSeekHarnessBackend) bin() string {
	if strings.TrimSpace(d.Binary) != "" {
		return d.Binary
	}
	if resolved := ResolveDeepSeekHarnessBinary(); resolved != "" {
		return resolved
	}
	return "dsh"
}

func deepSeekHarnessNativeSessionID(session *store.Session) string {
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

func (d DeepSeekHarnessBackend) RunTurn(ctx context.Context, session *store.Session, prompt string, outputSchema map[string]any, _ <-chan string) (*TurnResult, error) {
	args := []string{"--profile", "headless", "--json"}
	var resumeID string
	if session != nil {
		resumeID = deepSeekHarnessNativeSessionID(session)
		if resumeID == "" && session.Ownership != "managed" {
			_, resumeID = ParseSessionURI(session.SessionURI)
		}
		if resumeID != "" {
			args = append(args, "--session-id", resumeID)
			NotifyNativeSessionBinding(ctx, NativeSessionBinding{
				NativeID:  resumeID,
				NativeURI: "lap://deepseek-harness/" + resumeID,
				Surface:   "cli",
			})
		}
	}
	if pm := strings.TrimSpace(d.PermissionMode); pm != "" {
		args = append(args, "--permission-mode", pm)
	}
	ap := strings.TrimSpace(d.ApprovalPolicy)
	if ap == "" {
		ap = "never"
	}
	args = append(args, "--approval-policy", ap)

	effectivePrompt := prompt
	if outputSchema != nil {
		if schemaBytes, err := json.Marshal(outputSchema); err == nil {
			effectivePrompt = fmt.Sprintf("%s\n\nRespond ONLY with valid JSON conforming to this schema:\n%s", prompt, string(schemaBytes))
		}
	}
	if strings.HasPrefix(effectivePrompt, "-") && effectivePrompt != "-" {
		args = append(args, "--", effectivePrompt)
	} else {
		args = append(args, effectivePrompt)
	}

	cmd := exec.CommandContext(ctx, d.bin(), args...)
	if session != nil && strings.TrimSpace(session.Cwd) != "" {
		cmd.Dir = session.Cwd
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()

	output, nativeSessionID, streamErr := parseDeepSeekHarnessHeadlessOutput(stdout.Bytes())
	if nativeSessionID == "" {
		nativeSessionID = resumeID
	}
	if nativeSessionID != "" {
		if session != nil {
			caps := map[string]any{}
			if session.CapabilitiesJSON != "" {
				_ = json.Unmarshal([]byte(session.CapabilitiesJSON), &caps)
			}
			caps["nativeSessionId"] = nativeSessionID
			caps["nativeSessionUri"] = "lap://deepseek-harness/" + nativeSessionID
			if _, hasSurface := caps["surface"]; !hasSurface {
				caps["surface"] = "cli"
			}
			if b, err := json.Marshal(caps); err == nil {
				session.CapabilitiesJSON = string(b)
			}
		}
		NotifyNativeSessionBinding(ctx, NativeSessionBinding{
			NativeID:  nativeSessionID,
			NativeURI: "lap://deepseek-harness/" + nativeSessionID,
			Surface:   "cli",
		})
	}

	if runErr != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = streamErr
		}
		if detail == "" {
			detail = strings.TrimSpace(output)
		}
		return nil, fmt.Errorf("dsh headless failed: %w: %s", runErr, detail)
	}
	if streamErr != "" && output == "" {
		return nil, fmt.Errorf("dsh headless reported error: %s", streamErr)
	}

	res := &TurnResult{
		Status: "completed",
		Output: output,
	}
	if outputSchema != nil && output != "" {
		var parsed any
		if err := json.Unmarshal([]byte(output), &parsed); err == nil {
			res.StructuredOutput = parsed
		} else if trimmed := extractJSONBlock(output); trimmed != "" {
			if err := json.Unmarshal([]byte(trimmed), &parsed); err == nil {
				res.StructuredOutput = parsed
			}
		}
	}
	return res, nil
}

func extractJSONBlock(s string) string {
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, "```") {
		if nl := strings.IndexByte(s, '\n'); nl >= 0 {
			s = s[nl+1:]
		}
		if end := strings.LastIndex(s, "```"); end >= 0 {
			s = s[:end]
		}
		return strings.TrimSpace(s)
	}
	return s
}

func parseDeepSeekHarnessHeadlessOutput(raw []byte) (output string, sessionID string, errMsg string) {
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	var textChunks []string
	var finalText string
	var hasFinal bool

	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var ev map[string]any
		if json.Unmarshal(line, &ev) != nil {
			continue
		}
		if sid, ok := ev["sessionId"].(string); ok && strings.TrimSpace(sid) != "" {
			sessionID = strings.TrimSpace(sid)
		}
		evType, _ := ev["type"].(string)
		switch evType {
		case "text":
			if t, ok := ev["text"].(string); ok && t != "" {
				textChunks = append(textChunks, t)
			}
		case "final":
			hasFinal = true
			if t, ok := ev["text"].(string); ok {
				finalText = t
			}
			if reason, ok := ev["reason"].(map[string]any); ok {
				if kind, _ := reason["kind"].(string); kind == "error" {
					if eObj, ok := reason["error"].(map[string]any); ok {
						msg, _ := eObj["message"].(string)
						code, _ := eObj["code"].(string)
						if code != "" && msg != "" {
							errMsg = code + ": " + msg
						} else if msg != "" {
							errMsg = msg
						} else if code != "" {
							errMsg = code
						}
					}
				}
			}
		case "error":
			if msg, ok := ev["message"].(string); ok && strings.TrimSpace(msg) != "" {
				errMsg = strings.TrimSpace(msg)
			} else if msg, ok := ev["error"].(string); ok && strings.TrimSpace(msg) != "" {
				errMsg = strings.TrimSpace(msg)
			}
		}
	}

	if hasFinal && finalText != "" {
		return finalText, sessionID, errMsg
	}
	if len(textChunks) > 0 {
		return strings.Join(textChunks, ""), sessionID, errMsg
	}
	if hasFinal {
		return finalText, sessionID, errMsg
	}
	return strings.TrimSpace(string(raw)), sessionID, errMsg
}

// DeepSeekHarnessAdopt resumes an existing DeepSeek Harness session via
// `dsh --profile headless --json --session-id <id> <prompt>`.
func DeepSeekHarnessAdopt(ctx context.Context, req AdoptRequest) (*AdoptResult, error) {
	if _, err := NormalizeOnConflict(req.OnConflict); err != nil {
		return nil, err
	}
	_, sessionID := ParseSessionURI(req.SessionURI)
	if sessionID == "" {
		return nil, fmt.Errorf("invalid deepseek-harness session URI %q", req.SessionURI)
	}
	bin := ResolveDeepSeekHarnessBinary()
	if bin == "" {
		bin = "dsh"
	}
	args := []string{"--profile", "headless", "--json", "--session-id", sessionID, "--approval-policy", "never"}
	prompt := strings.TrimSpace(req.Prompt)
	if prompt == "" {
		prompt = "Summarize current status."
	}
	if strings.HasPrefix(prompt, "-") && prompt != "-" {
		args = append(args, "--", prompt)
	} else {
		args = append(args, prompt)
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = strings.TrimSpace(stdout.String())
		}
		return nil, fmt.Errorf("deepseek-harness adopt failed: %w: %s", err, detail)
	}
	output, _, streamErr := parseDeepSeekHarnessHeadlessOutput(stdout.Bytes())
	if streamErr != "" && output == "" {
		return nil, fmt.Errorf("deepseek-harness adopt failed: %s", streamErr)
	}
	return &AdoptResult{
		SessionURI: req.SessionURI,
		Mode:       "resumed",
		Output:     output,
	}, nil
}
