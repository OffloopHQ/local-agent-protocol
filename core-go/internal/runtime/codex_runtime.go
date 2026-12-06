package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// CodexBackend executes turns and lifecycle operations via the official codex CLI.
type CodexBackend struct {
	Binary string
	Model  string
}

func (c CodexBackend) Name() string { return "codex" }

func (c CodexBackend) bin() string {
	if strings.TrimSpace(c.Binary) != "" {
		return c.Binary
	}
	return "codex"
}

func codexNativeThreadID(session *store.Session) string {
	if session == nil || strings.TrimSpace(session.CapabilitiesJSON) == "" {
		return ""
	}
	var caps struct {
		NativeThreadID string `json:"nativeThreadId"`
	}
	if json.Unmarshal([]byte(session.CapabilitiesJSON), &caps) == nil {
		return strings.TrimSpace(caps.NativeThreadID)
	}
	return ""
}

func (c CodexBackend) RunTurn(ctx context.Context, session *store.Session, prompt string, outputSchema map[string]any, _ <-chan string) (*TurnResult, error) {
	var args []string
	if nativeID := codexNativeThreadID(session); nativeID != "" {
		// Turn 2+: resume the existing native Codex thread so prior turn context is preserved.
		args = []string{"exec", "resume", nativeID, "--json", "--full-auto", "--skip-git-repo-check"}
	} else {
		args = []string{"exec", "--json", "--skip-git-repo-check", "-s", "workspace-write"}
	}
	if session != nil && strings.TrimSpace(session.Cwd) != "" {
		args = append(args, "-C", session.Cwd)
	}
	if strings.TrimSpace(c.Model) != "" {
		args = append(args, "-m", c.Model)
	}

	var tmpSchemaPath string
	if outputSchema != nil {
		normalized := normalizeOpenAISchema(outputSchema)
		b, err := json.Marshal(normalized)
		if err != nil {
			return nil, fmt.Errorf("marshal codex output schema: %w", err)
		}
		f, err := os.CreateTemp("", "lap-codex-schema-*.json")
		if err != nil {
			return nil, fmt.Errorf("create temp codex schema file: %w", err)
		}
		tmpSchemaPath = f.Name()
		defer os.Remove(tmpSchemaPath)
		if _, err := f.Write(b); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("write codex schema file: %w", err)
		}
		_ = f.Close()
		args = append(args, "--output-schema", tmpSchemaPath)
	}

	args = append(args, prompt)

	cmd := exec.CommandContext(ctx, c.bin(), args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("codex exec failed: %w: %s", err, strings.TrimSpace(stderr.String()))
	}

	output, nativeThreadID := parseCodexExecJSONL(stdout.Bytes())
	if nativeThreadID != "" && session != nil {
		caps := map[string]any{}
		if session.CapabilitiesJSON != "" {
			_ = json.Unmarshal([]byte(session.CapabilitiesJSON), &caps)
		}
		caps["nativeThreadId"] = nativeThreadID
		if b, err := json.Marshal(caps); err == nil {
			session.CapabilitiesJSON = string(b)
		}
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

// normalizeOpenAISchema clones a JSON Schema and ensures every object node sets
// additionalProperties: false as required by OpenAI Structured Outputs.
func normalizeOpenAISchema(schema map[string]any) map[string]any {
	out := make(map[string]any, len(schema)+1)
	for k, v := range schema {
		switch sub := v.(type) {
		case map[string]any:
			if k == "properties" {
				props := make(map[string]any, len(sub))
				for pk, pv := range sub {
					if pm, ok := pv.(map[string]any); ok {
						props[pk] = normalizeOpenAISchema(pm)
					} else {
						props[pk] = pv
					}
				}
				out[k] = props
			} else {
				out[k] = normalizeOpenAISchema(sub)
			}
		default:
			out[k] = v
		}
	}
	if t, _ := out["type"].(string); t == "object" {
		if _, exists := out["additionalProperties"]; !exists {
			out["additionalProperties"] = false
		}
	}
	return out
}

// extractCodexFinalMessage parses JSONL events from `codex exec --json` and returns the
// final assistant message, falling back to trimmed raw stdout when not JSONL.
func extractCodexFinalMessage(raw []byte) string {
	msg, _ := parseCodexExecJSONL(raw)
	return msg
}

func parseCodexExecJSONL(raw []byte) (string, string) {
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	var lastMsg, threadID string
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var ev map[string]any
		if err := json.Unmarshal(line, &ev); err != nil {
			continue
		}
		if tid, ok := ev["thread_id"].(string); ok && tid != "" && threadID == "" {
			threadID = tid
		}
		if item, ok := ev["item"].(map[string]any); ok {
			itemType, _ := item["type"].(string)
			if itemType == "agent_message" || itemType == "assistant_message" || itemType == "message" {
				if text := extractTextField(item); text != "" {
					lastMsg = text
				}
			}
		}
		if msg, ok := ev["message"].(string); ok && msg != "" {
			lastMsg = msg
		}
		if text, ok := ev["output_text"].(string); ok && text != "" {
			lastMsg = text
		}
		if res, ok := ev["result"].(string); ok && res != "" {
			lastMsg = res
		}
	}
	if lastMsg != "" {
		return lastMsg, threadID
	}
	return strings.TrimSpace(string(raw)), threadID
}

func extractTextField(m map[string]any) string {
	if s, ok := m["text"].(string); ok && s != "" {
		return s
	}
	if s, ok := m["content"].(string); ok && s != "" {
		return s
	}
	if arr, ok := m["content"].([]any); ok {
		var parts []string
		for _, elem := range arr {
			if em, ok := elem.(map[string]any); ok {
				if s, ok := em["text"].(string); ok && s != "" {
					parts = append(parts, s)
				}
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	return ""
}

// CodexQueue enqueues a follow-up message into a Codex thread via `codex queue`.
func CodexQueue(ctx context.Context, threadID, message string, resume bool) error {
	_, err := CodexQueueDetailed(ctx, threadID, message, resume)
	return err
}

// CodexQueueDetailed enqueues a follow-up message via `codex queue` and inspects the CLI output
// to truthfully report whether `--resume` actually woke the thread or emitted a resume warning.
func CodexQueueDetailed(ctx context.Context, threadID, message string, resume bool) (*CodexQueueReceipt, error) {
	args := []string{"queue", "--thread", threadID, "--message", message}
	if resume {
		args = append(args, "--resume")
	}
	cmd := exec.CommandContext(ctx, "codex", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("codex queue failed: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return parseCodexQueueOutput(string(out), resume), nil
}

func parseCodexQueueOutput(out string, resume bool) *CodexQueueReceipt {
	receipt := &CodexQueueReceipt{
		Queued:    true,
		Resumed:   false,
		RawOutput: out,
	}
	if !resume {
		return receipt
	}
	lower := strings.ToLower(out)
	warningPhrases := []string{
		"warning",
		"failed to resume",
		"could not resume",
		"daemon not running",
		"no local daemon",
		"unable to resume",
		"not running",
	}
	for _, phrase := range warningPhrases {
		if strings.Contains(lower, phrase) {
			receipt.Warning = strings.TrimSpace(out)
			return receipt
		}
	}
	receipt.Resumed = true
	return receipt
}

// CodexAdopt adopts an existing Codex thread via resume, queue, or fork.
func CodexAdopt(ctx context.Context, req AdoptRequest) (*AdoptResult, error) {
	onConflict, err := NormalizeOnConflict(req.OnConflict)
	if err != nil {
		return nil, err
	}
	_, threadID := ParseSessionURI(req.SessionURI)
	if threadID == "" {
		return nil, fmt.Errorf("invalid codex session URI %q", req.SessionURI)
	}

	switch onConflict {
	case "queue":
		if err := CodexQueue(ctx, threadID, req.Prompt, true); err != nil {
			return nil, err
		}
		return &AdoptResult{
			SessionURI: req.SessionURI,
			Mode:       "queued",
		}, nil

	case "fork":
		args := []string{"exec", "fork", threadID, "--json", "--skip-git-repo-check"}
		if strings.TrimSpace(req.Prompt) != "" {
			args = append(args, req.Prompt)
		}
		cmd := exec.CommandContext(ctx, "codex", args...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return nil, fmt.Errorf("codex exec fork failed: %w: %s", err, strings.TrimSpace(stderr.String()))
		}
		msg, _ := parseCodexExecJSONL(stdout.Bytes())
		return &AdoptResult{
			SessionURI: req.SessionURI,
			Mode:       "forked",
			Output:     msg,
		}, nil

	default:
		args := []string{"exec", "resume", threadID, "--json", "--skip-git-repo-check"}
		if strings.TrimSpace(req.Prompt) != "" {
			args = append(args, req.Prompt)
		}
		cmd := exec.CommandContext(ctx, "codex", args...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return nil, fmt.Errorf("codex exec resume failed: %w: %s", err, strings.TrimSpace(stderr.String()))
		}
		msg, _ := parseCodexExecJSONL(stdout.Bytes())
		return &AdoptResult{
			SessionURI: req.SessionURI,
			Mode:       "resumed",
			Output:     msg,
		}, nil
	}
}

// CodexAppServerProxySteer sends a JSON-RPC `turn/steer` request via `codex app-server proxy`.
func CodexAppServerProxySteer(ctx context.Context, sockPath, threadID, expectedTurnID, message string) (*SteerReceipt, error) {
	args := []string{"app-server", "proxy"}
	if strings.TrimSpace(sockPath) != "" {
		args = append(args, "--sock", sockPath)
	}

	params := map[string]any{
		"threadId": threadID,
		"input": []map[string]any{
			{"type": "text", "text": message},
		},
	}
	if expectedTurnID != "" {
		params["expectedTurnId"] = expectedTurnID
	}
	rawParams, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	reqBytes, err := json.Marshal(rpc.Request{
		JSONRPC: "2.0",
		ID:      1,
		Method:  "turn/steer",
		Params:  rawParams,
	})
	if err != nil {
		return nil, err
	}

	cmd := exec.CommandContext(ctx, "codex", args...)
	cmd.Stdin = bytes.NewReader(append(reqBytes, '\n'))
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("codex app-server proxy steer failed: %w: %s", err, strings.TrimSpace(stderr.String()))
	}

	var resp struct {
		Result struct {
			TurnID string `json:"turnId"`
		} `json:"result"`
		Error *rpc.Error `json:"error"`
	}
	line := bytes.TrimSpace(stdout.Bytes())
	if idx := bytes.IndexByte(line, '\n'); idx >= 0 {
		line = bytes.TrimSpace(line[:idx])
	}
	if len(line) > 0 {
		if err := json.Unmarshal(line, &resp); err == nil {
			if resp.Error != nil {
				return &SteerReceipt{
					TurnID:            expectedTurnID,
					DeliveryStatus:    "rejected_turn_ended",
					EffectiveStrategy: "inject",
				}, resp.Error
			}
			turnID := resp.Result.TurnID
			if turnID == "" {
				turnID = expectedTurnID
			}
			return &SteerReceipt{
				TurnID:            turnID,
				DeliveryStatus:    "accepted_in_turn",
				EffectiveStrategy: "inject",
			}, nil
		}
	}

	return &SteerReceipt{
		TurnID:            expectedTurnID,
		DeliveryStatus:    "accepted_in_turn",
		EffectiveStrategy: "inject",
	}, nil
}

// CodexCloud wraps `codex cloud list|status|diff|apply|exec`.
func CodexCloud(ctx context.Context, subcmd string, args ...string) (string, error) {
	switch subcmd {
	case "list", "status", "diff", "apply", "exec":
	default:
		return "", fmt.Errorf("unsupported codex cloud subcommand %q (expected list|status|diff|apply|exec)", subcmd)
	}
	cmdArgs := append([]string{"cloud", subcmd}, args...)
	cmd := exec.CommandContext(ctx, "codex", cmdArgs...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("codex cloud %s failed: %w: %s", subcmd, err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)), nil
}
