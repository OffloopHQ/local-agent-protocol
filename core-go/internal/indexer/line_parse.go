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
			argText, files := extractCodexToolInput(itemType, toolName, item)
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
			outText := extractCodexToolOutputText(item["output"])
			if outText == "" {
				outText = stringFromMap(item, "text")
			}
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

const (
	maxCodexPatchScanBytes = 256 * 1024
	maxCodexPatchFiles     = 64
	maxCodexPatchPathBytes = 512
)

func extractCodexToolInput(itemType, toolName string, item map[string]any) (string, []string) {
	var raw any
	if itemType == "custom_tool_call" {
		raw = item["input"]
		if isEmptyCodexRawInput(raw) {
			raw = item["arguments"]
		}
	} else {
		raw = item["arguments"]
	}

	var files []string
	var argText string
	switch a := raw.(type) {
	case string:
		argText = strings.TrimSpace(a)
		if argText != "" {
			var argMap map[string]any
			if json.Unmarshal([]byte(argText), &argMap) == nil {
				files = append(files, extractFilesFromMap(argMap)...)
			} else if itemType == "custom_tool_call" && strings.EqualFold(toolName, "apply_patch") {
				files = append(files, extractCodexPatchFiles(a)...)
			}
		}
	case map[string]any:
		files = append(files, extractFilesFromMap(a)...)
		if b, err := json.Marshal(a); err == nil {
			argText = string(b)
		}
	case []any:
		argText = extractCodexToolOutputText(a)
	}
	return argText, files
}

func isEmptyCodexRawInput(v any) bool {
	if v == nil {
		return true
	}
	if s, ok := v.(string); ok {
		return strings.TrimSpace(s) == ""
	}
	return false
}

// extractCodexPatchFiles parses file paths from complete Codex apply_patch blocks
// (`*** Begin Patch` ... `*** End Patch`), covering Add, Update, Delete, and Move to.
func extractCodexPatchFiles(patch string) []string {
	if len(patch) == 0 {
		return nil
	}
	if len(patch) > maxCodexPatchScanBytes {
		patch = patch[:maxCodexPatchScanBytes]
	}
	lines := strings.Split(patch, "\n")
	var out []string
	seen := make(map[string]struct{})
	inPatch := false
	var blockPaths []string

	flush := func() {
		for _, p := range blockPaths {
			if _, dup := seen[p]; dup {
				continue
			}
			if len(out) >= maxCodexPatchFiles {
				break
			}
			seen[p] = struct{}{}
			out = append(out, p)
		}
		blockPaths = blockPaths[:0]
	}

	for _, rawLine := range lines {
		line := strings.TrimSuffix(rawLine, "\r")
		trimmed := strings.TrimSpace(line)
		if !inPatch {
			if trimmed == "*** Begin Patch" {
				inPatch = true
				blockPaths = blockPaths[:0]
			}
			continue
		}
		if trimmed == "*** End Patch" {
			flush()
			inPatch = false
			if len(out) >= maxCodexPatchFiles {
				break
			}
			continue
		}
		for _, prefix := range []string{
			"*** Add File: ",
			"*** Update File: ",
			"*** Delete File: ",
			"*** Move to: ",
		} {
			if strings.HasPrefix(line, prefix) {
				cand := strings.TrimSpace(strings.TrimPrefix(line, prefix))
				if isSafeCodexPatchPath(cand) {
					blockPaths = append(blockPaths, cand)
				}
				break
			}
		}
	}
	return out
}

func isSafeCodexPatchPath(p string) bool {
	if p == "" || len(p) > maxCodexPatchPathBytes {
		return false
	}
	for i := 0; i < len(p); i++ {
		if p[i] < 0x20 || p[i] == 0x7f {
			return false
		}
	}
	return true
}

// extractCodexToolOutputText aligns with openai/codex FunctionCallOutputBody::to_text(),
// extracting plain text from strings, structured content-item arrays, or bounded allowlisted maps
// while explicitly skipping image/audio/encrypted/unknown payloads.
func extractCodexToolOutputText(v any) string {
	return extractCodexToolOutputValue(v, 0)
}

func extractCodexToolOutputValue(v any, depth int) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case []any:
		parts := make([]string, 0, len(x))
		for _, elem := range x {
			switch blk := elem.(type) {
			case string:
				if s := strings.TrimSpace(blk); s != "" {
					parts = append(parts, s)
				}
			case map[string]any:
				if s := extractCodexToolOutputBlockText(blk); s != "" {
					parts = append(parts, s)
				}
			}
		}
		return strings.Join(parts, "\n")
	case map[string]any:
		return extractCodexToolOutputMap(x, depth)
	default:
		return ""
	}
}

func isAllowlistedCodexTextBlock(blk map[string]any) bool {
	if len(blk) == 0 {
		return false
	}
	if rawType, hasType := blk["type"]; hasType {
		t, ok := rawType.(string)
		if !ok {
			return false
		}
		switch strings.ToLower(strings.TrimSpace(t)) {
		case "input_text", "output_text", "text":
			return true
		case "":
		default:
			return false
		}
	}
	for _, forbidden := range []string{"encrypted_content", "image_url", "audio_url", "file_id", "data"} {
		if _, exists := blk[forbidden]; exists {
			return false
		}
	}
	return true
}

func extractCodexToolOutputBlockText(blk map[string]any) string {
	if !isAllowlistedCodexTextBlock(blk) {
		return ""
	}
	return stringFromMap(blk, "text", "output_text", "input_text")
}

func extractCodexToolOutputMap(m map[string]any, depth int) string {
	if !isAllowlistedCodexTextBlock(m) {
		return ""
	}
	if s := stringFromMap(m, "text", "output_text", "input_text"); s != "" {
		return s
	}
	if depth > 0 {
		return ""
	}
	if nested, ok := m["output"]; ok {
		if s := extractCodexToolOutputValue(nested, depth+1); s != "" {
			return s
		}
	}
	if nested, ok := m["content"]; ok {
		if s := extractCodexToolOutputValue(nested, depth+1); s != "" {
			return s
		}
	}
	return ""
}

// codexLegacyV1ToolProjection reproduces the exact legacy v1 Codex tool projection for
// response_item tool calls and tool outputs and reports whether the v1 projection
// differs from the current v2 parser output.
func codexLegacyV1ToolProjection(obj map[string]any, maxBytes int) (ParsedDiskEvent, bool) {
	if stringFromMap(obj, "type") != "response_item" {
		return ParsedDiskEvent{}, false
	}
	item, _ := obj["payload"].(map[string]any)
	if item == nil {
		item = obj
	}
	itemType := stringFromMap(item, "type")
	turnID := stringFromMap(item, "id", "call_id", "turn_id")

	var v1 ParsedDiskEvent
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
		v1 = ParsedDiskEvent{
			TurnID:       turnID,
			Role:         "assistant",
			Kind:         "tool_call",
			ToolName:     toolName,
			FilesTouched: normalizeFilesTouched(files),
			Text:         truncateSnippet(snippet, maxBytes),
		}

	case "function_call_output", "custom_tool_call_output":
		outText := stringFromMap(item, "output", "text")
		v1 = ParsedDiskEvent{
			TurnID:       turnID,
			Role:         "tool",
			Kind:         "tool_result",
			FilesTouched: nil,
			Text:         truncateSnippet(outText, maxBytes),
		}

	default:
		return ParsedDiskEvent{}, false
	}

	v2Events := parseCodexLineEvents(obj, maxBytes)
	if len(v2Events) != 1 {
		return ParsedDiskEvent{}, false
	}
	v2 := v2Events[0]
	v2.FilesTouched = normalizeFilesTouched(v2.FilesTouched)
	if v1.Text == v2.Text && marshalFilesTouched(v1.FilesTouched) == marshalFilesTouched(v2.FilesTouched) {
		return ParsedDiskEvent{}, false
	}
	return v1, true
}
