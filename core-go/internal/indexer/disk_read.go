package indexer

import (
	"context"
	"encoding/json"
	"os"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// LoadTranscriptEventsFromDisk parses a session's raw disk transcript file directly into
// memory WITHOUT writing any rows back to SQLite transcript_events. Used as an on-demand
// fallback when inspecting or handing off an archived session whose SQLite transcript_events
// were pruned by retention.
func LoadTranscriptEventsFromDisk(ctx context.Context, st *store.Store, sess *store.Session) ([]store.TranscriptEvent, error) {
	if sess == nil {
		return nil, nil
	}
	filePath := resolveSessionDiskTranscriptPath(ctx, st, sess)
	if filePath == "" {
		return nil, nil
	}
	fi, err := os.Stat(filePath)
	if err != nil || fi.IsDir() || fi.Size() == 0 {
		return nil, nil
	}

	drv := strings.ToLower(strings.TrimSpace(sess.Driver))
	switch drv {
	case "claude-code", "claude", "claude-cowork":
		return loadClaudeEventsFromDisk(ctx, sess.SessionURI, filePath)
	case "codex":
		return loadCodexEventsFromDisk(ctx, sess.SessionURI, filePath)
	case "antigravity", "agy":
		return loadAntigravityEventsFromDisk(ctx, sess.SessionURI, filePath)
	default:
		// Generic JSONL fallback: attempt Claude-style then Codex-style line parsing.
		if evs, err := loadClaudeEventsFromDisk(ctx, sess.SessionURI, filePath); err == nil && len(evs) > 0 {
			return evs, nil
		}
		return loadCodexEventsFromDisk(ctx, sess.SessionURI, filePath)
	}
}

func resolveSessionDiskTranscriptPath(ctx context.Context, st *store.Store, sess *store.Session) string {
	caps := parseCapsMap(sess.CapabilitiesJSON)
	for _, key := range []string{"transcriptPath", "rolloutPath", "rawFile"} {
		if p := stringFromMap(caps, key); p != "" {
			if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
				return p
			}
		}
	}
	if st != nil {
		if sources, err := st.ListTranscriptSourcesForSession(ctx, sess.SessionURI); err == nil {
			for _, src := range sources {
				if p := strings.TrimSpace(src.Locator); p != "" {
					if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
						return p
					}
				}
			}
		}
	}
	drv := strings.ToLower(strings.TrimSpace(sess.Driver))
	switch drv {
	case "codex":
		if p := ResolveCodexRolloutPath(sess.SessionURI); p != "" {
			return p
		}
	case "claude-code", "claude", "claude-cowork":
		d := drv
		if d == "claude" {
			d = "claude-code"
		}
		if p := ResolveClaudeTranscriptPath(d, sess.SessionURI); p != "" {
			return p
		}
	}
	return ""
}

func loadClaudeEventsFromDisk(ctx context.Context, sessionURI, filePath string) ([]store.TranscriptEvent, error) {
	lines, _, mtimeMs, err := readJSONLLinesIncremental(ctx, filePath, 0)
	if err != nil {
		return nil, err
	}
	var out []store.TranscriptEvent
	seq := 0
	for _, ln := range lines {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var obj map[string]any
		if json.Unmarshal(ln.Data, &obj) != nil {
			continue
		}
		ts := parseTimestampMs(obj["timestamp"], parseTimestampMs(obj["created_at"], mtimeMs))
		turnID := stringFromMap(obj, "uuid", "turn_id", "turnId", "id")
		lineType := strings.ToLower(stringFromMap(obj, "type"))
		parsed := parseClaudeLineEvents(obj, lineType, turnID, ln.RawOffset, ln.RawLen, ts)
		for _, pe := range parsed {
			seq++
			out = append(out, store.TranscriptEvent{
				SessionURI:   sessionURI,
				TurnID:       pe.turnID,
				Seq:          seq,
				Role:         pe.role,
				Kind:         pe.kind,
				ToolName:     pe.toolName,
				FilesTouched: marshalFilesTouched(pe.filesTouched),
				TextSnippet:  pe.text,
				RawFile:      filePath,
				RawOffset:    pe.rawOffset,
				RawLen:       pe.rawLen,
				CreatedAt:    pe.createdAt,
			})
		}
	}
	return out, nil
}

func loadCodexEventsFromDisk(ctx context.Context, sessionURI, filePath string) ([]store.TranscriptEvent, error) {
	lines, _, mtimeMs, err := readJSONLLinesIncremental(ctx, filePath, 0)
	if err != nil {
		return nil, err
	}
	var out []store.TranscriptEvent
	seq := 0
	add := func(turnID, role, kind, toolName string, files []string, text string, rawOffset, rawLen, createdAt int64) {
		seq++
		out = append(out, store.TranscriptEvent{
			SessionURI:   sessionURI,
			TurnID:       turnID,
			Seq:          seq,
			Role:         role,
			Kind:         kind,
			ToolName:     toolName,
			FilesTouched: marshalFilesTouched(files),
			TextSnippet:  truncateSnippet(text, maxSnippetBytes),
			RawFile:      filePath,
			RawOffset:    rawOffset,
			RawLen:       rawLen,
			CreatedAt:    createdAt,
		})
	}
	for _, ln := range lines {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var obj map[string]any
		if json.Unmarshal(ln.Data, &obj) != nil {
			continue
		}
		evType := stringFromMap(obj, "type")
		ts := parseTimestampMs(obj["timestamp"], mtimeMs)
		payload, _ := obj["payload"].(map[string]any)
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
				var files []string
				var argText string
				switch a := item["arguments"].(type) {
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
				add(turnID, "assistant", "tool_call", toolName, files, strings.TrimSpace(toolName+" "+argText), ln.RawOffset, ln.RawLen, ts)
			case "function_call_output", "custom_tool_call_output":
				add(turnID, "tool", "tool_result", "", nil, stringFromMap(item, "output", "text"), ln.RawOffset, ln.RawLen, ts)
			case "reasoning":
				if text := extractCodexText(item); text != "" {
					add(turnID, "assistant", "thinking", "", nil, text, ln.RawOffset, ln.RawLen, ts)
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
					add(turnID, role, kind, toolName, files, text, ln.RawOffset, ln.RawLen, ts)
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
				role, kind = "user", "message"
			case "agent_message":
				role, kind = "assistant", "message"
			case "agent_reasoning":
				role, kind = "assistant", "thinking"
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
				role, kind = "tool", "tool_result"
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
				add(turnID, role, kind, toolName, files, text, ln.RawOffset, ln.RawLen, ts)
			}
		}
	}
	return out, nil
}

func loadAntigravityEventsFromDisk(ctx context.Context, sessionURI, filePath string) ([]store.TranscriptEvent, error) {
	lines, _, mtimeMs, err := readJSONLLinesIncremental(ctx, filePath, 0)
	if err != nil {
		return nil, err
	}
	var out []store.TranscriptEvent
	seq := 0
	add := func(turnID, role, kind, toolName string, files []string, text string, rawOffset, rawLen, createdAt int64) {
		seq++
		out = append(out, store.TranscriptEvent{
			SessionURI:   sessionURI,
			TurnID:       turnID,
			Seq:          seq,
			Role:         role,
			Kind:         kind,
			ToolName:     toolName,
			FilesTouched: marshalFilesTouched(files),
			TextSnippet:  truncateSnippet(text, maxSnippetBytes),
			RawFile:      filePath,
			RawOffset:    rawOffset,
			RawLen:       rawLen,
			CreatedAt:    createdAt,
		})
	}
	for _, ln := range lines {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var obj map[string]any
		if json.Unmarshal(ln.Data, &obj) != nil {
			continue
		}
		evType := strings.ToUpper(stringFromMap(obj, "type"))
		ts := parseAntigravityTime(obj["created_at"], mtimeMs)
		turnID := antigravityTurnID(obj)
		switch evType {
		case "USER_INPUT":
			if text := stringFromMap(obj, "content"); text != "" {
				add(turnID, "user", "message", "", nil, text, ln.RawOffset, ln.RawLen, ts)
			}
		case "PLANNER_RESPONSE":
			if content := stringFromMap(obj, "content"); content != "" {
				add(turnID, "assistant", "message", "", nil, content, ln.RawOffset, ln.RawLen, ts)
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
						add(turnID, "assistant", "tool_call", toolName, files, snippet, ln.RawOffset, ln.RawLen, ts)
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
				add(turnID, "tool", kind, "", nil, text, ln.RawOffset, ln.RawLen, ts)
			}
		}
	}
	return out, nil
}
