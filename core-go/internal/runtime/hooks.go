package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// ClaudeHookInput represents the JSON payload Claude Code / Desktop Code Tab passes on stdin to hooks.
type ClaudeHookInput struct {
	SessionID      string `json:"session_id"`
	Cwd            string `json:"cwd"`
	HookEventName  string `json:"hook_event_name"`
	StopHookActive bool   `json:"stop_hook_active"`
}

// ClaudeStopHookOutput is the JSON response expected by Claude Code Stop hooks to continue
// processing newly arrived peer messages before going idle.
type ClaudeStopHookOutput struct {
	Decision string `json:"decision"`
	Reason   string `json:"reason,omitempty"`
}

// AntigravityHookInput represents the camelCase JSON payload Google Antigravity (App, IDE, CLI)
// passes on stdin to lifecycle hooks declared in ~/.gemini/config/hooks.json.
// Reference: https://antigravity.google/docs/hooks
type AntigravityHookInput struct {
	ConversationID     string   `json:"conversationId"`
	HookEventName      string   `json:"hookEventName"`
	Cwd                string   `json:"cwd"`
	WorkspacePaths     []string `json:"workspacePaths"`
	TranscriptPath     string   `json:"transcriptPath"`
	TerminationReason  string   `json:"terminationReason"`
	FullyIdle          bool     `json:"fullyIdle"`
	ContinuationActive bool     `json:"continuationActive"`
}

// ClaudeHookOutput is the JSON response expected by Claude Code hooks on stdout.
type ClaudeHookOutput struct {
	HookSpecificOutput *ClaudeHookSpecificOutput `json:"hookSpecificOutput,omitempty"`
}

type ClaudeHookSpecificOutput struct {
	HookEventName     string `json:"hookEventName,omitempty"`
	AdditionalContext string `json:"additionalContext,omitempty"`
}

// AntigravityInjectStep matches the official injectSteps schema for SessionStart / PreInvocation hooks.
type AntigravityInjectStep struct {
	SystemMessage *AntigravitySystemMessage `json:"systemMessage,omitempty"`
}

type AntigravitySystemMessage struct {
	SystemMessage string         `json:"systemMessage"`
	Metadata      map[string]any `json:"metadata,omitempty"`
}

type AntigravityInjectOutput struct {
	InjectSteps []AntigravityInjectStep `json:"injectSteps,omitempty"`
}

type AntigravityStopOutput struct {
	Decision string `json:"decision"`
	Reason   string `json:"reason,omitempty"`
}

// HandleHookCheck bridges Claude Code / Desktop Code Tab AND Google Antigravity (App, IDE, CLI)
// lifecycle hooks with the LAP SQLite mailbox.
//
// For Antigravity hooks (`conversationId` present):
//   - SessionStart / PreInvocation: injects undelivered peer messages via `injectSteps` and sets
//     `delivered_at` (`delivered_unacked`) WITHOUT setting `acked_at` (`recipientRead` stays false
//     until the recipient explicitly acknowledges via `agent_send(mode='ack')`).
//   - Stop: when `!continuationActive` and normal termination (`""` or `"NO_TOOL_CALL"`), returns
//     `{"decision":"continue","reason":"..."}` if undelivered peer messages arrived during the turn;
//     otherwise returns `{"decision":"allow"}` without consuming messages.
func HandleHookCheck(ctx context.Context, st *store.Store, stdin io.Reader, stdout io.Writer) error {
	return HandleHookCheckWithEvent(ctx, st, "", stdin, stdout)
}

// HandleHookCheckWithEvent runs HandleHookCheck with an optional CLI `--event` fallback.
func HandleHookCheckWithEvent(ctx context.Context, st *store.Store, fallbackEvent string, stdin io.Reader, stdout io.Writer) error {
	if st == nil {
		return errors.New("store is required")
	}
	if stdout == nil {
		return errors.New("stdout writer is required")
	}

	var raw []byte
	if stdin != nil {
		var err error
		raw, err = io.ReadAll(stdin)
		if err != nil {
			return fmt.Errorf("read hook stdin: %w", err)
		}
	}

	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		_, err := io.WriteString(stdout, "{}\n")
		return err
	}

	// Check for Google Antigravity camelCase hook payload (`conversationId`).
	var agyInput AntigravityHookInput
	if err := json.Unmarshal([]byte(trimmed), &agyInput); err != nil {
		return fmt.Errorf("parse hook stdin json: %w", err)
	}
	if strings.TrimSpace(agyInput.ConversationID) != "" {
		return handleAntigravityHookCheck(ctx, st, agyInput, fallbackEvent, stdout)
	}

	// Fallback: Claude Code / Desktop Code Tab snake_case hook payload (`session_id`).
	var input ClaudeHookInput
	if err := json.Unmarshal([]byte(trimmed), &input); err != nil {
		return fmt.Errorf("parse hook stdin json: %w", err)
	}
	if strings.TrimSpace(input.SessionID) == "" {
		_, err := io.WriteString(stdout, "{}\n")
		return err
	}
	if strings.TrimSpace(input.HookEventName) == "" && strings.TrimSpace(fallbackEvent) != "" {
		input.HookEventName = strings.TrimSpace(fallbackEvent)
	}
	return handleClaudeHookCheck(ctx, st, input, stdout)
}

func handleClaudeHookCheck(ctx context.Context, st *store.Store, input ClaudeHookInput, stdout io.Writer) error {
	uri := "lap://claude-code/" + strings.TrimSpace(input.SessionID)
	now := time.Now().UnixMilli()

	// Preserve existing session metadata (transcriptPath, title, preview, desktopSource,
	// PID, GitBranch, and live running status) while marking ownership=attached and hookAttached=true.
	existing, gErr := st.GetSession(ctx, uri)
	caps := map[string]any{}
	var sess *store.Session
	if gErr == nil && existing != nil {
		if existing.CapabilitiesJSON != "" && existing.CapabilitiesJSON != "{}" {
			_ = json.Unmarshal([]byte(existing.CapabilitiesJSON), &caps)
		}
		caps["hookAttached"] = true
		capsBytes, _ := json.Marshal(caps)
		sessCopy := *existing
		if sessCopy.Ownership != "managed" && strings.TrimSpace(sessCopy.SocketPath) == "" {
			sessCopy.Ownership = "attached"
		}
		if strings.TrimSpace(input.Cwd) != "" && sessCopy.Cwd == "" {
			sessCopy.Cwd = strings.TrimSpace(input.Cwd)
		}
		if sessCopy.Status == "" || sessCopy.Status == "stopped" {
			sessCopy.Status = "idle"
		}
		sessCopy.CapabilitiesJSON = string(capsBytes)
		sessCopy.UpdatedAt = now
		sess = &sessCopy
	} else {
		caps["hookAttached"] = true
		capsBytes, _ := json.Marshal(caps)
		sess = &store.Session{
			SessionURI:       uri,
			Driver:           "claude-code",
			Ownership:        "attached",
			Cwd:              strings.TrimSpace(input.Cwd),
			Status:           "idle",
			CapabilitiesJSON: string(capsBytes),
			UpdatedAt:        now,
		}
	}
	if err := st.UpsertSession(ctx, sess); err != nil {
		return fmt.Errorf("upsert attached claude session: %w", err)
	}

	// Stop hook loop guard: if Claude Code is already continuing from a Stop hook, allow exit.
	if strings.EqualFold(strings.TrimSpace(input.HookEventName), "Stop") && input.StopHookActive {
		_, err := io.WriteString(stdout, "{}\n")
		return err
	}

	// Deliver each queued message once via hook injection without faking read_acked:
	// set delivered_at (`delivered_unacked`) and keep acked_at NULL (`recipientRead=false`)
	// until the recipient explicitly acknowledges via agent_send(mode="ack").
	msgs, err := st.UndeliveredInboxMessages(ctx, uri, 20)
	if err != nil {
		return fmt.Errorf("read undelivered inbox messages: %w", err)
	}
	if len(msgs) == 0 {
		_, err := io.WriteString(stdout, "{}\n")
		return err
	}

	ids := make([]string, 0, len(msgs))
	var sb strings.Builder
	sb.WriteString("[LAP Peer Messages]\n")
	for _, m := range msgs {
		ids = append(ids, m.ID)
		if m.Channel != "" {
			fmt.Fprintf(&sb, "- [%s from %s #%s] %s\n", m.ID, m.FromURI, m.Channel, m.Body)
		} else {
			fmt.Fprintf(&sb, "- [%s from %s] %s\n", m.ID, m.FromURI, m.Body)
		}
	}
	fmt.Fprintf(&sb, "After processing, acknowledge with agent_send({sessionUri: %q, mode: \"ack\", messageIds: %s}).", uri, mustJSONStringArray(ids))

	if _, err := st.MarkMessagesDelivered(ctx, ids, now); err != nil {
		return fmt.Errorf("mark inbox messages delivered: %w", err)
	}

	eventName := strings.TrimSpace(input.HookEventName)
	if strings.EqualFold(eventName, "Stop") {
		out := ClaudeStopHookOutput{
			Decision: "block",
			Reason:   strings.TrimRight(sb.String(), "\n"),
		}
		b, err := json.Marshal(out)
		if err != nil {
			return err
		}
		_, err = stdout.Write(append(b, '\n'))
		return err
	}
	if eventName == "" {
		eventName = "UserPromptSubmit"
	}
	out := ClaudeHookOutput{
		HookSpecificOutput: &ClaudeHookSpecificOutput{
			HookEventName:     eventName,
			AdditionalContext: strings.TrimRight(sb.String(), "\n"),
		},
	}
	b, err := json.Marshal(out)
	if err != nil {
		return err
	}
	_, err = stdout.Write(append(b, '\n'))
	return err
}

func inferAntigravitySurfaceFromPath(transcriptPath string) string {
	p := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(transcriptPath), "\\", "/"))
	switch {
	case strings.Contains(p, "/antigravity-ide/") || strings.HasSuffix(p, "/antigravity-ide"):
		return "ide"
	case strings.Contains(p, "/antigravity-cli/") || strings.HasSuffix(p, "/antigravity-cli"):
		return "cli"
	case strings.Contains(p, "/antigravity/"):
		return "app"
	default:
		return ""
	}
}

func formatAntigravityHookMessages(uri string, msgs []store.Message) (string, []string) {
	ids := make([]string, 0, len(msgs))
	var sb strings.Builder
	fmt.Fprintf(&sb, "[LAP Peer Messages for %s]\n", uri)
	for _, m := range msgs {
		ids = append(ids, m.ID)
		if m.Channel != "" {
			fmt.Fprintf(&sb, "- [%s from %s #%s] %s\n", m.ID, m.FromURI, m.Channel, m.Body)
		} else {
			fmt.Fprintf(&sb, "- [%s from %s] %s\n", m.ID, m.FromURI, m.Body)
		}
	}
	fmt.Fprintf(&sb, "After processing, acknowledge with agent_send({sessionUri: %q, mode: \"ack\", messageIds: %s}).", uri, mustJSONStringArray(ids))
	return sb.String(), ids
}

func mustJSONStringArray(items []string) string {
	b, err := json.Marshal(items)
	if err != nil {
		return "[]"
	}
	return string(b)
}

func isAntigravityNormalStopReason(reason string) bool {
	r := strings.ToUpper(strings.TrimSpace(reason))
	return r == "" || r == "NO_TOOL_CALL"
}

func handleAntigravityHookCheck(ctx context.Context, st *store.Store, input AntigravityHookInput, fallbackEvent string, stdout io.Writer) error {
	convID := strings.TrimSpace(input.ConversationID)
	uri := "lap://antigravity/" + convID
	eventName := strings.TrimSpace(input.HookEventName)
	if eventName == "" {
		eventName = strings.TrimSpace(fallbackEvent)
	}
	if eventName == "" {
		eventName = "PreInvocation"
	}

	cwd := strings.TrimSpace(input.Cwd)
	if cwd == "" && len(input.WorkspacePaths) > 0 {
		cwd = strings.TrimSpace(input.WorkspacePaths[0])
	}
	inferredSurface := inferAntigravitySurfaceFromPath(input.TranscriptPath)

	// Preserve existing session metadata (status, title, preview, surface) and mark hookAttached=true.
	existing, gErr := st.GetSession(ctx, uri)
	caps := map[string]any{}
	var sess *store.Session
	now := time.Now().UnixMilli()
	if gErr == nil && existing != nil {
		if existing.CapabilitiesJSON != "" && existing.CapabilitiesJSON != "{}" {
			_ = json.Unmarshal([]byte(existing.CapabilitiesJSON), &caps)
		}
		if _, hasSurf := caps["surface"]; !hasSurf && inferredSurface != "" {
			caps["surface"] = inferredSurface
		}
		caps["hookAttached"] = true
		if strings.TrimSpace(input.TranscriptPath) != "" {
			if _, hasTP := caps["transcriptPath"]; !hasTP {
				caps["transcriptPath"] = strings.TrimSpace(input.TranscriptPath)
			}
		}
		capsBytes, _ := json.Marshal(caps)
		sessCopy := *existing
		if sessCopy.Cwd == "" && cwd != "" {
			sessCopy.Cwd = cwd
		}
		sessCopy.CapabilitiesJSON = string(capsBytes)
		sessCopy.UpdatedAt = now
		sess = &sessCopy
	} else {
		if inferredSurface != "" {
			caps["surface"] = inferredSurface
		}
		caps["hookAttached"] = true
		if strings.TrimSpace(input.TranscriptPath) != "" {
			caps["transcriptPath"] = strings.TrimSpace(input.TranscriptPath)
		}
		capsBytes, _ := json.Marshal(caps)
		sess = &store.Session{
			SessionURI:       uri,
			Driver:           "antigravity",
			Ownership:        "attached",
			Cwd:              cwd,
			Status:           "idle",
			CapabilitiesJSON: string(capsBytes),
			UpdatedAt:        now,
		}
	}
	if err := st.UpsertSession(ctx, sess); err != nil {
		return fmt.Errorf("upsert hook-attached antigravity session: %w", err)
	}

	switch eventName {
	case "PreToolUse":
		_, err := io.WriteString(stdout, "{\"decision\":\"allow\"}\n")
		return err
	case "PostToolUse", "PostInvocation":
		_, err := io.WriteString(stdout, "{}\n")
		return err
	case "Stop":
		// Loop guard & user-cancel/error respect: never force-continue if already continuing or aborted.
		if input.ContinuationActive || !isAntigravityNormalStopReason(input.TerminationReason) {
			_, err := io.WriteString(stdout, "{\"decision\":\"allow\"}\n")
			return err
		}
		msgs, err := st.UndeliveredInboxMessages(ctx, uri, 20)
		if err != nil {
			return fmt.Errorf("read undelivered inbox messages: %w", err)
		}
		if len(msgs) == 0 {
			_, err := io.WriteString(stdout, "{\"decision\":\"allow\"}\n")
			return err
		}
		text, ids := formatAntigravityHookMessages(uri, msgs)
		if _, err := st.MarkMessagesDelivered(ctx, ids, now); err != nil {
			return fmt.Errorf("mark inbox messages delivered: %w", err)
		}
		out := AntigravityStopOutput{
			Decision: "continue",
			Reason:   text,
		}
		b, err := json.Marshal(out)
		if err != nil {
			return err
		}
		_, err = stdout.Write(append(b, '\n'))
		return err
	default:
		// SessionStart / PreInvocation: inject undelivered peer messages once via systemMessage
		// while keeping acked_at NULL (delivered_unacked; recipientRead remains false).
		msgs, err := st.UndeliveredInboxMessages(ctx, uri, 20)
		if err != nil {
			return fmt.Errorf("read undelivered inbox messages: %w", err)
		}
		if len(msgs) == 0 {
			_, err := io.WriteString(stdout, "{}\n")
			return err
		}
		text, ids := formatAntigravityHookMessages(uri, msgs)
		if _, err := st.MarkMessagesDelivered(ctx, ids, now); err != nil {
			return fmt.Errorf("mark inbox messages delivered: %w", err)
		}
		out := AntigravityInjectOutput{
			InjectSteps: []AntigravityInjectStep{
				{
					SystemMessage: &AntigravitySystemMessage{
						SystemMessage: text,
						Metadata: map[string]any{
							"source":     "lap",
							"messageIds": ids,
						},
					},
				},
			},
		}
		b, err := json.Marshal(out)
		if err != nil {
			return err
		}
		_, err = stdout.Write(append(b, '\n'))
		return err
	}
}
