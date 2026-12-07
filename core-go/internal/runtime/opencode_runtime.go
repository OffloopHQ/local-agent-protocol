package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// OpenCodeBackend executes turns via `opencode run --format json`.
type OpenCodeBackend struct {
	Binary string
	Model  string
}

func (o OpenCodeBackend) Name() string { return "opencode" }

func (o OpenCodeBackend) bin() string {
	if strings.TrimSpace(o.Binary) != "" {
		return o.Binary
	}
	return "opencode"
}

func openCodeNativeSessionID(session *store.Session) string {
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

func (o OpenCodeBackend) RunTurn(ctx context.Context, session *store.Session, prompt string, outputSchema map[string]any, _ <-chan string) (*TurnResult, error) {
	args := []string{"run", "--format", "json"}
	var resumeID string
	if session != nil {
		resumeID = openCodeNativeSessionID(session)
		if resumeID == "" && session.Ownership == "attached" {
			_, resumeID = ParseSessionURI(session.SessionURI)
		}
		if resumeID != "" {
			args = append(args, "-s", resumeID)
			NotifyNativeSessionBinding(ctx, NativeSessionBinding{
				NativeID:  resumeID,
				NativeURI: "lap://opencode/" + resumeID,
				Surface:   "cli",
			})
		}
	}
	if strings.TrimSpace(o.Model) != "" {
		args = append(args, "-m", o.Model)
	}
	args = append(args, prompt)

	cmd := exec.CommandContext(ctx, o.bin(), args...)
	if session != nil && strings.TrimSpace(session.Cwd) != "" {
		cmd.Dir = session.Cwd
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("opencode run failed: %w: %s", err, strings.TrimSpace(stderr.String()))
	}

	output, nativeSessionID := parseOpenCodeOutput(stdout.Bytes())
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
			caps["nativeSessionUri"] = "lap://opencode/" + nativeSessionID
			if b, err := json.Marshal(caps); err == nil {
				session.CapabilitiesJSON = string(b)
			}
		}
		NotifyNativeSessionBinding(ctx, NativeSessionBinding{
			NativeID:  nativeSessionID,
			NativeURI: "lap://opencode/" + nativeSessionID,
			Surface:   "cli",
		})
	}
	res := &TurnResult{
		Status: "completed",
		Output: output,
	}
	if outputSchema != nil && output != "" {
		var parsed any
		if err := json.Unmarshal([]byte(output), &parsed); err == nil {
			res.StructuredOutput = parsed
		}
	}
	return res, nil
}

func extractOpenCodeOutput(raw []byte) string {
	out, _ := parseOpenCodeOutput(raw)
	return out
}

func parseOpenCodeOutput(raw []byte) (string, string) {
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	var chunks []string
	var sessionID string
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var ev map[string]any
		if err := json.Unmarshal(line, &ev); err != nil {
			continue
		}
		if sessionID == "" {
			for _, k := range []string{"sessionID", "sessionId", "session_id"} {
				if sid, ok := ev[k].(string); ok && strings.TrimSpace(sid) != "" {
					sessionID = strings.TrimSpace(sid)
					break
				}
			}
		}
		if part, ok := ev["part"].(map[string]any); ok {
			if sessionID == "" {
				for _, k := range []string{"sessionID", "sessionId", "session_id"} {
					if sid, ok := part[k].(string); ok && strings.TrimSpace(sid) != "" {
						sessionID = strings.TrimSpace(sid)
						break
					}
				}
			}
			if text, ok := part["text"].(string); ok && text != "" {
				chunks = append(chunks, text)
			}
		} else if text, ok := ev["text"].(string); ok && text != "" {
			chunks = append(chunks, text)
		} else if content, ok := ev["content"].(string); ok && content != "" {
			chunks = append(chunks, content)
		}
	}
	if len(chunks) > 0 {
		return strings.Join(chunks, ""), sessionID
	}
	return strings.TrimSpace(string(raw)), sessionID
}

// OpenCodeAdopt resumes an existing OpenCode session via `opencode run --format json -s <id> <prompt>`.
func OpenCodeAdopt(ctx context.Context, req AdoptRequest) (*AdoptResult, error) {
	if _, err := NormalizeOnConflict(req.OnConflict); err != nil {
		return nil, err
	}
	_, sessionID := ParseSessionURI(req.SessionURI)
	if sessionID == "" {
		return nil, fmt.Errorf("invalid opencode session URI %q", req.SessionURI)
	}
	args := []string{"run", "--format", "json", "-s", sessionID}
	if strings.TrimSpace(req.Prompt) != "" {
		args = append(args, req.Prompt)
	}
	cmd := exec.CommandContext(ctx, "opencode", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("opencode adopt failed: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return &AdoptResult{
		SessionURI: req.SessionURI,
		Mode:       "resumed",
		Output:     extractOpenCodeOutput(out),
	}, nil
}
