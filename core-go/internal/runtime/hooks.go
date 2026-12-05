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
	SessionID     string `json:"session_id"`
	Cwd           string `json:"cwd"`
	HookEventName string `json:"hook_event_name"`
}

// ClaudeHookOutput is the JSON response expected by Claude Code hooks on stdout.
type ClaudeHookOutput struct {
	HookSpecificOutput *ClaudeHookSpecificOutput `json:"hookSpecificOutput,omitempty"`
}

type ClaudeHookSpecificOutput struct {
	HookEventName     string `json:"hookEventName,omitempty"`
	AdditionalContext string `json:"additionalContext,omitempty"`
}

// HandleHookCheck bridges Claude Code / Desktop Code Tab lifecycle hooks with the LAP SQLite mailbox.
// It registers/refreshes the attached session, pulls up to 20 unacked messages, acknowledges them,
// and emits Claude hook JSON to stdout.
func HandleHookCheck(ctx context.Context, st *store.Store, stdin io.Reader, stdout io.Writer) error {
	if st == nil {
		return errors.New("store is required")
	}
	if stdout == nil {
		return errors.New("stdout writer is required")
	}

	var input ClaudeHookInput
	if stdin != nil {
		raw, err := io.ReadAll(stdin)
		if err != nil {
			return fmt.Errorf("read hook stdin: %w", err)
		}
		if len(strings.TrimSpace(string(raw))) > 0 {
			if err := json.Unmarshal(raw, &input); err != nil {
				return fmt.Errorf("parse hook stdin json: %w", err)
			}
		}
	}

	if strings.TrimSpace(input.SessionID) == "" {
		_, err := io.WriteString(stdout, "{}\n")
		return err
	}

	uri := "lap://claude-code/" + strings.TrimSpace(input.SessionID)
	sess := &store.Session{
		SessionURI: uri,
		Driver:     "claude-code",
		Ownership:  "attached",
		Cwd:        input.Cwd,
		Status:     "idle",
		UpdatedAt:  time.Now().UnixMilli(),
	}
	if err := st.UpsertSession(ctx, sess); err != nil {
		return fmt.Errorf("upsert attached claude session: %w", err)
	}

	msgs, err := st.InboxMessages(ctx, uri, 20)
	if err != nil {
		return fmt.Errorf("read inbox messages: %w", err)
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
			fmt.Fprintf(&sb, "- [%s #%s] %s\n", m.FromURI, m.Channel, m.Body)
		} else {
			fmt.Fprintf(&sb, "- [%s] %s\n", m.FromURI, m.Body)
		}
	}

	if _, err := st.AckMessages(ctx, ids); err != nil {
		return fmt.Errorf("ack inbox messages: %w", err)
	}

	eventName := input.HookEventName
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
