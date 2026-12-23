package indexer

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// ParsedDiskEvent is the canonical, ordered event extracted from a single raw JSONL line.
// Transcript indexers (maxBytes = maxSnippetBytes), disk fallback readers, and downstream
// source verifiers (maxBytes = 0 for untruncated disk text) share this exact extraction logic
// so indexed rows and verified disk events cannot drift.
type ParsedDiskEvent struct {
	TurnID       string
	Role         string
	Kind         string
	ToolName     string
	FilesTouched []string
	Text         string
}

// TruncateSnippet applies the indexer's UTF-8 rune-safe byte truncation rule.
// maxBytes <= 0 returns strings.TrimSpace(s) without truncation.
func TruncateSnippet(s string, maxBytes int) string {
	return truncateSnippet(s, maxBytes)
}

func claudeLineTurnID(obj map[string]any) string {
	return stringFromMap(obj, "uuid", "turn_id", "turnId", "id")
}

func newTranscriptEventFromParsed(sessionURI, filePath string, ev ParsedDiskEvent, rawOffset, rawLen, createdAt int64) *store.TranscriptEvent {
	return &store.TranscriptEvent{
		SessionURI:   sessionURI,
		TurnID:       ev.TurnID,
		Role:         ev.Role,
		Kind:         ev.Kind,
		ToolName:     ev.ToolName,
		FilesTouched: marshalFilesTouched(ev.FilesTouched),
		TextSnippet:  ev.Text,
		RawFile:      filePath,
		RawOffset:    rawOffset,
		RawLen:       rawLen,
		CreatedAt:    createdAt,
	}
}

// ParseDiskLineEvents re-parses one raw JSONL line for provider using the exact
// event-extraction rules of the corresponding indexer, returning untruncated Text
// in canonical emission order.
func ParseDiskLineEvents(provider string, rawLine []byte) ([]ParsedDiskEvent, error) {
	var obj map[string]any
	if err := json.Unmarshal(rawLine, &obj); err != nil {
		return nil, fmt.Errorf("invalid JSONL record: %w", err)
	}
	var parsed []ParsedDiskEvent
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "antigravity", "agy":
		parsed = parseAntigravityLineEvents(obj, 0)
	case "codex":
		parsed = parseCodexLineEvents(obj, 0)
	case "claude-code", "claude", "claude-cowork":
		lineType := strings.ToLower(stringFromMap(obj, "type"))
		turnID := claudeLineTurnID(obj)
		evs := parseClaudeLineEventsWithCap(obj, lineType, turnID, 0, 0, 0, 0)
		parsed = make([]ParsedDiskEvent, 0, len(evs))
		for _, ev := range evs {
			parsed = append(parsed, ParsedDiskEvent{
				TurnID:       ev.turnID,
				Role:         ev.role,
				Kind:         ev.kind,
				ToolName:     ev.toolName,
				FilesTouched: ev.filesTouched,
				Text:         ev.text,
			})
		}
	default:
		return nil, fmt.Errorf("unsupported provider for disk line verification: %q", provider)
	}
	for i := range parsed {
		parsed[i].FilesTouched = normalizeFilesTouched(parsed[i].FilesTouched)
	}
	return parsed, nil
}

func parseAntigravityLineEvents(obj map[string]any, maxBytes int) []ParsedDiskEvent {
	evType := strings.ToUpper(stringFromMap(obj, "type"))
	turnID := antigravityTurnID(obj)
	var events []ParsedDiskEvent

	switch evType {
	case "USER_INPUT":
		text := stringFromMap(obj, "content")
		if text != "" {
			events = append(events, ParsedDiskEvent{
				TurnID: turnID,
				Role:   "user",
				Kind:   "message",
				Text:   truncateSnippet(text, maxBytes),
			})
		}

	case "PLANNER_RESPONSE":
		if content := stringFromMap(obj, "content"); content != "" {
			events = append(events, ParsedDiskEvent{
				TurnID: turnID,
				Role:   "assistant",
				Kind:   "message",
				Text:   truncateSnippet(content, maxBytes),
			})
		}
		if tcs, ok := obj["tool_calls"].([]any); ok {
			for _, item := range tcs {
				tc, ok := item.(map[string]any)
				if !ok {
					continue
				}
				toolName := stringFromMap(tc, "name", "tool_name")
				var files []string
				var argText string
				if argsMap, ok := tc["args"].(map[string]any); ok {
					files = extractAntigravityFiles(argsMap)
					if b, err := json.Marshal(argsMap); err == nil {
						argText = string(b)
					}
				} else if argsStr, ok := tc["args"].(string); ok {
					argText = argsStr
					var parsed map[string]any
					if json.Unmarshal([]byte(argsStr), &parsed) == nil {
						files = extractAntigravityFiles(parsed)
					}
				}
				snippet := strings.TrimSpace(toolName + " " + argText)
				if toolName != "" || snippet != "" {
					events = append(events, ParsedDiskEvent{
						TurnID:       turnID,
						Role:         "assistant",
						Kind:         "tool_call",
						ToolName:     toolName,
						FilesTouched: files,
						Text:         truncateSnippet(snippet, maxBytes),
					})
				}
			}
		}

	case "GENERIC":
		status := strings.ToUpper(stringFromMap(obj, "status"))
		kind := "tool_result"
		if strings.Contains(status, "ERR") || strings.Contains(status, "FAIL") {
			kind = "error"
		}
		text := stringFromMap(obj, "content")
		if text != "" || kind == "error" {
			if text == "" {
				text = status
			}
			events = append(events, ParsedDiskEvent{
				TurnID: turnID,
				Role:   "tool",
				Kind:   kind,
				Text:   truncateSnippet(text, maxBytes),
			})
		}
	}
	return events
}

func parseCodexLineEvents(obj map[string]any, maxBytes int) []ParsedDiskEvent {
	evType := stringFromMap(obj, "type")
	payload, _ := obj["payload"].(map[string]any)
	var events []ParsedDiskEvent

	switch evType {
	case "response_item":
		item := payload
		if item == nil {
			item = obj
		}
		itemType := stringFromMap(item, "type")
		turnID := stringFromMap(item, "id", "call_id", "turn_id")

		switch itemType {
		case "function_call", "custom_tool_call":
			toolName := stringFromMap(item, "name")
			argsRaw := item["arguments"]
			var files []string
			var argText string
			switch a := argsRaw.(type) {
			case string:
				argText = a
				var argMap map[string]any
				if json.Unmarshal([]byte(a), &argMap) == nil {
					files = append(files, extractFilesFromMap(argMap)...)
				}
			case map[string]any:
				files = append(files, extractFilesFromMap(a)...)
				if b, err := json.Marshal(a); err == nil {
					argText = string(b)
				}
			}
			snippet := strings.TrimSpace(toolName + " " + argText)
			events = append(events, ParsedDiskEvent{
				TurnID:       turnID,
				Role:         "assistant",
				Kind:         "tool_call",
				ToolName:     toolName,
				FilesTouched: files,
				Text:         truncateSnippet(snippet, maxBytes),
			})

		case "function_call_output", "custom_tool_call_output":
			outText := stringFromMap(item, "output", "text")
			events = append(events, ParsedDiskEvent{
				TurnID: turnID,
				Role:   "tool",
				Kind:   "tool_result",
				Text:   truncateSnippet(outText, maxBytes),
			})

		case "reasoning":
			text := extractCodexText(item)
			if text != "" {
				events = append(events, ParsedDiskEvent{
					TurnID: turnID,
					Role:   "assistant",
					Kind:   "thinking",
					Text:   truncateSnippet(text, maxBytes),
				})
			}

		default:
			role := normalizeRole(stringFromMap(item, "role"), "assistant")
			text := extractCodexText(item)
			toolName := stringFromMap(item, "tool_name", "name")
			files := extractFilesFromMap(item)
			kind := "message"
			if toolName != "" {
				kind = "tool_call"
			}
			if text != "" || toolName != "" {
				events = append(events, ParsedDiskEvent{
					TurnID:       turnID,
					Role:         role,
					Kind:         kind,
					ToolName:     toolName,
					FilesTouched: files,
					Text:         truncateSnippet(text, maxBytes),
				})
			}
		}

	case "event_msg":
		msg := payload
		if msg == nil {
			msg = obj
		}
		subType := stringFromMap(msg, "type")
		turnID := stringFromMap(msg, "turn_id", "call_id", "id")
		role := normalizeRole(stringFromMap(msg, "role"), "")
		kind := "message"
		toolName := stringFromMap(msg, "tool_name", "name")
		files := extractFilesFromMap(msg)
		text := extractCodexText(msg)

		switch subType {
		case "user_message":
			role = "user"
			kind = "message"
		case "agent_message":
			role = "assistant"
			kind = "message"
		case "agent_reasoning":
			role = "assistant"
			kind = "thinking"
		case "exec_command_begin", "mcp_tool_call_begin", "patch_apply_begin":
			if role == "" {
				role = "assistant"
			}
			kind = "tool_call"
			if toolName == "" {
				toolName = subType
			}
			if cmdArr, ok := msg["command"].([]any); ok && text == "" {
				parts := make([]string, 0, len(cmdArr))
				for _, p := range cmdArr {
					if s, ok := p.(string); ok {
						parts = append(parts, s)
					}
				}
				text = strings.Join(parts, " ")
			}
		case "exec_command_end", "mcp_tool_call_end", "patch_apply_end":
			role = "tool"
			kind = "tool_result"
		case "error":
			if role == "" {
				role = "system"
			}
			kind = "error"
		default:
			if role == "" {
				role = "assistant"
			}
			if toolName != "" {
				kind = "tool_call"
			}
		}

		if text != "" || toolName != "" {
			events = append(events, ParsedDiskEvent{
				TurnID:       turnID,
				Role:         role,
				Kind:         kind,
				ToolName:     toolName,
				FilesTouched: files,
				Text:         truncateSnippet(text, maxBytes),
			})
		}
	}
	return events
}
