package indexer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func syncClaude(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	if !LiveCLIProbesDisabled() {
		syncClaudeLiveAgents(ctx, st, rep)
	}

	maxFiles := effectiveMaxFiles(opts)
	if home := ClaudeHome(); home != "" {
		syncClaudeProjectJSONL(ctx, st, home, maxFiles, rep)
	}

	if appSupport := ClaudeAppSupport(); appSupport != "" {
		syncClaudeDesktopMetadata(ctx, st, appSupport, maxFiles, rep)
		syncClaudeCoworkJSONL(ctx, st, appSupport, maxFiles, rep)
	}
}

func syncClaudeLiveAgents(ctx context.Context, st *store.Store, rep *SyncReport) {
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	cmd := exec.CommandContext(probeCtx, "claude", "agents", "--json", "--all")
	out, err := cmd.Output()
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("claude agents probe failed: %v", err))
		return
	}
	rep.SourcesScanned++

	items := extractJSONObjectList(out, "agents", "sessions", "items", "data")
	for _, item := range items {
		id := stringFromMap(item, "sessionId", "session_id", "id")
		if id == "" {
			continue
		}
		rawStatus := stringFromMap(item, "status", "state")
		status := "stopped"
		ownership := "observed"
		if rawStatus != "" {
			status = mapExternalStatus(rawStatus)
			if status != "stopped" {
				ownership = "attached"
			}
		}
		pid := int(sqliteAnyToInt64(item["pid"]))
		agentPath := stringFromMap(item, "path")
		if agentPath == "" {
			if name := stringFromMap(item, "agentName", "agent_name", "name"); name != "" {
				agentPath = "/root/" + name
			}
		}
		capsJSON := "{}"
		if kind := stringFromMap(item, "kind"); kind != "" {
			if b, err := json.Marshal(map[string]any{"kind": kind}); err == nil {
				capsJSON = string(b)
			}
		}
		updatedAt := parseTimestampMs(
			item["updatedAt"],
			parseTimestampMs(
				item["updated_at"],
				parseTimestampMs(
					item["startedAt"],
					parseTimestampMs(item["started_at"], time.Now().UnixMilli()),
				),
			),
		)
		sess := &store.Session{
			SessionURI:       "lap://claude-code/" + id,
			Driver:           "claude-code",
			Path:             agentPath,
			Ownership:        ownership,
			Cwd:              stringFromMap(item, "cwd", "projectPath", "workingDirectory"),
			GitBranch:        stringFromMap(item, "gitBranch", "git_branch", "branch"),
			PID:              pid,
			Status:           status,
			CapabilitiesJSON: capsJSON,
			UpdatedAt:        updatedAt,
		}
		if upserted, err := upsertSessionPreserving(ctx, st, sess, true); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("claude live upsert %s: %v", sess.SessionURI, err))
		} else if upserted {
			rep.SessionsUpserted++
		}
	}
}

func syncClaudeProjectJSONL(ctx context.Context, st *store.Store, claudeHome string, maxFiles int, rep *SyncReport) {
	files := collectFiles(filepath.Join(claudeHome, "projects"), ".jsonl", maxFiles)
	for _, filePath := range files {
		if ctx.Err() != nil {
			return
		}
		syncClaudeJSONLFile(ctx, st, filePath, "claude-code", "lap://claude-code/", rep)
	}
}

func syncClaudeCoworkJSONL(ctx context.Context, st *store.Store, appSupport string, maxFiles int, rep *SyncReport) {
	files := collectFiles(filepath.Join(appSupport, "local-agent-mode-sessions"), ".jsonl", maxFiles)
	for _, filePath := range files {
		if ctx.Err() != nil {
			return
		}
		syncClaudeJSONLFile(ctx, st, filePath, "claude-cowork", "lap://claude-cowork/", rep)
	}
}

type claudeParsedEvent struct {
	turnID       string
	role         string
	kind         string
	toolName     string
	filesTouched []string
	text         string
	rawOffset    int64
	rawLen       int64
	createdAt    int64
}

func syncClaudeJSONLFile(ctx context.Context, st *store.Store, filePath, driver, uriPrefix string, rep *SyncReport) {
	rep.SourcesScanned++
	sourceID := driver + ":jsonl:" + filePath

	existingSrc, err := st.GetTranscriptSource(ctx, sourceID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s get source %s: %v", driver, filePath, err))
		return
	}
	startOffset := parseOffsetCursor(existingSrc)

	lines, newOffset, mtimeMs, err := readJSONLLinesIncremental(filePath, startOffset)
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s read jsonl %s: %v", driver, filePath, err))
		return
	}
	if len(lines) == 0 && existingSrc != nil && newOffset == startOffset {
		return
	}

	sessionID := ""
	if existingSrc != nil && strings.HasPrefix(existingSrc.SessionURI, uriPrefix) {
		sessionID = strings.TrimPrefix(existingSrc.SessionURI, uriPrefix)
	}

	var cwd, gitBranch, agentPath string
	var events []claudeParsedEvent

	for _, ln := range lines {
		var obj map[string]any
		if err := json.Unmarshal(ln.Data, &obj); err != nil {
			continue
		}

		if sid := stringFromMap(obj, "sessionId", "session_id"); sid != "" {
			sessionID = sid
		}
		if c := stringFromMap(obj, "cwd", "projectPath", "workingDirectory"); c != "" {
			cwd = c
		}
		if b := stringFromMap(obj, "gitBranch", "git_branch"); b != "" {
			gitBranch = b
		}
		isSidechain, _ := obj["isSidechain"].(bool)
		agentName := stringFromMap(obj, "agentName", "agent_name")
		if isSidechain && agentName != "" {
			agentPath = "/root/" + agentName
		}

		ts := parseTimestampMs(obj["timestamp"], parseTimestampMs(obj["created_at"], mtimeMs))
		turnID := stringFromMap(obj, "uuid", "turn_id", "turnId", "id")
		lineType := strings.ToLower(stringFromMap(obj, "type"))

		parsed := parseClaudeLineEvents(obj, lineType, turnID, ln.RawOffset, ln.RawLen, ts)
		events = append(events, parsed...)
	}

	if sessionID == "" {
		sessionID = deriveSessionIDFromFilename(filePath)
	}
	sessionURI := uriPrefix + sessionID

	existingSess, _ := st.GetSession(ctx, sessionURI)
	if existingSess == nil || cwd != "" || gitBranch != "" || agentPath != "" {
		sess := &store.Session{
			SessionURI: sessionURI,
			Driver:     driver,
			Path:       agentPath,
			Ownership:  "observed",
			Cwd:        cwd,
			GitBranch:  gitBranch,
			Status:     "stopped",
			UpdatedAt:  mtimeMs,
		}
		if upserted, err := upsertSessionPreserving(ctx, st, sess, false); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s upsert session %s: %v", driver, sessionURI, err))
		} else if upserted && existingSess == nil {
			rep.SessionsUpserted++
		}
	}

	if len(events) > 0 {
		seq, err := st.NextTranscriptSeq(ctx, sessionURI)
		if err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s next seq %s: %v", driver, sessionURI, err))
			return
		}
		batch := make([]*store.TranscriptEvent, 0, len(events))
		for _, pe := range events {
			batch = append(batch, &store.TranscriptEvent{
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
			seq++
		}
		if err := st.InsertTranscriptEventsBatch(ctx, batch); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s insert events %s: %v", driver, sessionURI, err))
		} else {
			rep.EventsIndexed += len(batch)
		}
	}

	if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID:    sourceID,
		Driver:      driver,
		SessionURI:  sessionURI,
		SourceKind:  "jsonl",
		Locator:     filePath,
		CursorToken: strconv.FormatInt(newOffset, 10),
		MtimeMs:     mtimeMs,
	}); err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s upsert source %s: %v", driver, filePath, err))
	}
}

func parseClaudeLineEvents(obj map[string]any, lineType, turnID string, rawOffset, rawLen, ts int64) []claudeParsedEvent {
	// Standard Claude Code / Cowork message envelope: {type: "user"|"assistant"|"system", message: {role, content}}
	if msg, ok := obj["message"].(map[string]any); ok {
		role := normalizeRole(stringFromMap(msg, "role"), normalizeRole(lineType, "assistant"))
		return parseClaudeMessageContent(msg["content"], role, turnID, rawOffset, rawLen, ts)
	}

	// Fallback for flat audit lines (e.g., Cowork audit JSONL or system lines without nested message).
	switch lineType {
	case "user", "assistant", "system", "tool", "tool_use", "tool_result", "error", "message":
		role := normalizeRole(stringFromMap(obj, "role"), normalizeRole(lineType, "system"))
		if content, hasContent := obj["content"]; hasContent {
			if evs := parseClaudeMessageContent(content, role, turnID, rawOffset, rawLen, ts); len(evs) > 0 {
				return evs
			}
		}
		toolName := stringFromMap(obj, "tool_name", "toolName", "tool", "name")
		var files []string
		files = append(files, extractFilesFromMap(obj)...)
		if inp, ok := obj["input"].(map[string]any); ok {
			files = append(files, extractFilesFromMap(inp)...)
		}
		text := stringFromMap(obj, "text", "summary", "body", "message", "output")
		kind := "message"
		if lineType == "tool_use" || toolName != "" {
			kind = "tool_call"
		} else if lineType == "tool_result" {
			kind = "tool_result"
			role = "tool"
		} else if lineType == "error" {
			kind = "error"
		}
		if text == "" && toolName == "" {
			return nil
		}
		return []claudeParsedEvent{{
			turnID:       turnID,
			role:         role,
			kind:         kind,
			toolName:     toolName,
			filesTouched: files,
			text:         truncateSnippet(text, maxSnippetBytes),
			rawOffset:    rawOffset,
			rawLen:       rawLen,
			createdAt:    ts,
		}}
	default:
		// Generic audit line with role/text/content even if type is custom.
		if roleRaw := stringFromMap(obj, "role"); roleRaw != "" {
			role := normalizeRole(roleRaw, "assistant")
			if content, ok := obj["content"]; ok {
				return parseClaudeMessageContent(content, role, turnID, rawOffset, rawLen, ts)
			}
			if text := stringFromMap(obj, "text", "message"); text != "" {
				return []claudeParsedEvent{{
					turnID:    turnID,
					role:      role,
					kind:      "message",
					text:      truncateSnippet(text, maxSnippetBytes),
					rawOffset: rawOffset,
					rawLen:    rawLen,
					createdAt: ts,
				}}
			}
		}
	}
	return nil
}

func parseClaudeMessageContent(content any, role, turnID string, rawOffset, rawLen, ts int64) []claudeParsedEvent {
	switch c := content.(type) {
	case string:
		text := truncateSnippet(c, maxSnippetBytes)
		if text == "" {
			return nil
		}
		return []claudeParsedEvent{{
			turnID:    turnID,
			role:      role,
			kind:      "message",
			text:      text,
			rawOffset: rawOffset,
			rawLen:    rawLen,
			createdAt: ts,
		}}

	case []any:
		var out []claudeParsedEvent
		for _, elem := range c {
			blk, ok := elem.(map[string]any)
			if !ok {
				continue
			}
			blkType := strings.ToLower(stringFromMap(blk, "type"))
			switch blkType {
			case "text":
				if text := truncateSnippet(stringFromMap(blk, "text"), maxSnippetBytes); text != "" {
					out = append(out, claudeParsedEvent{
						turnID:    turnID,
						role:      role,
						kind:      "message",
						text:      text,
						rawOffset: rawOffset,
						rawLen:    rawLen,
						createdAt: ts,
					})
				}

			case "thinking":
				if text := truncateSnippet(stringFromMap(blk, "thinking", "text"), maxSnippetBytes); text != "" {
					out = append(out, claudeParsedEvent{
						turnID:    turnID,
						role:      role,
						kind:      "thinking",
						text:      text,
						rawOffset: rawOffset,
						rawLen:    rawLen,
						createdAt: ts,
					})
				}

			case "tool_use":
				toolName := stringFromMap(blk, "name")
				var files []string
				var inputStr string
				if inp, ok := blk["input"].(map[string]any); ok {
					files = append(files, extractFilesFromMap(inp)...)
					if b, err := json.Marshal(inp); err == nil {
						inputStr = string(b)
					}
				}
				snippet := strings.TrimSpace(toolName + " " + inputStr)
				out = append(out, claudeParsedEvent{
					turnID:       turnID,
					role:         "assistant",
					kind:         "tool_call",
					toolName:     toolName,
					filesTouched: files,
					text:         truncateSnippet(snippet, maxSnippetBytes),
					rawOffset:    rawOffset,
					rawLen:       rawLen,
					createdAt:    ts,
				})

			case "tool_result":
				kind := "tool_result"
				if isErr, _ := blk["is_error"].(bool); isErr {
					kind = "error"
				}
				resText := extractToolResultContent(blk["content"])
				out = append(out, claudeParsedEvent{
					turnID:    turnID,
					role:      "tool",
					kind:      kind,
					text:      truncateSnippet(resText, maxSnippetBytes),
					rawOffset: rawOffset,
					rawLen:    rawLen,
					createdAt: ts,
				})
			}
		}
		return out
	}
	return nil
}

func extractToolResultContent(v any) string {
	switch c := v.(type) {
	case string:
		return c
	case []any:
		var parts []string
		for _, elem := range c {
			if m, ok := elem.(map[string]any); ok {
				if t := stringFromMap(m, "text", "content"); t != "" {
					parts = append(parts, t)
				}
			} else if s, ok := elem.(string); ok && strings.TrimSpace(s) != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, "\n")
	case map[string]any:
		if t := stringFromMap(c, "text", "content", "output"); t != "" {
			return t
		}
	}
	return ""
}

func syncClaudeDesktopMetadata(ctx context.Context, st *store.Store, appSupport string, maxFiles int, rep *SyncReport) {
	// Strictly scan only .json files (never touch any .key files).
	files := collectFiles(filepath.Join(appSupport, "claude-code-sessions"), ".json", maxFiles)
	for _, filePath := range files {
		if ctx.Err() != nil {
			return
		}
		rep.SourcesScanned++

		data, err := os.ReadFile(filePath)
		if err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("claude desktop read %s: %v", filePath, err))
			continue
		}
		var meta map[string]any
		if err := json.Unmarshal(data, &meta); err != nil {
			continue
		}

		sessionID := stringFromMap(meta, "cliSessionId", "sessionId", "session_id", "id")
		if sessionID == "" {
			sessionID = deriveSessionIDFromFilename(filePath)
		}
		sessionURI := "lap://claude-code/" + sessionID

		fi, _ := os.Stat(filePath)
		fallbackMs := time.Now().UnixMilli()
		if fi != nil {
			fallbackMs = fi.ModTime().UnixMilli()
		}
		updatedAt := parseTimestampMs(meta["lastActivityAt"], parseTimestampMs(meta["updatedAt"], parseTimestampMs(meta["updated_at"], fallbackMs)))

		caps := map[string]any{}
		if title := stringFromMap(meta, "title", "name"); title != "" {
			caps["title"] = title
		}
		if model := stringFromMap(meta, "model"); model != "" {
			caps["model"] = model
		}
		if archived, ok := meta["isArchived"].(bool); ok && archived {
			caps["archived"] = true
		}
		if summary := stringFromMap(meta, "postTurnSummary"); summary != "" {
			caps["preview"] = truncateSnippet(summary, 512)
		}
		capsJSON := "{}"
		if len(caps) > 0 {
			if b, err := json.Marshal(caps); err == nil {
				capsJSON = string(b)
			}
		}

		existingSess, _ := st.GetSession(ctx, sessionURI)
		sess := &store.Session{
			SessionURI:       sessionURI,
			Driver:           "claude-code",
			Ownership:        "observed",
			Cwd:              stringFromMap(meta, "cwd", "projectPath", "workingDirectory", "originCwd"),
			GitBranch:        stringFromMap(meta, "gitBranch", "git_branch", "branch"),
			Status:           "stopped",
			CapabilitiesJSON: capsJSON,
			UpdatedAt:        updatedAt,
		}
		if upserted, err := upsertSessionPreserving(ctx, st, sess, false); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("claude desktop upsert %s: %v", sessionURI, err))
		} else if upserted && existingSess == nil {
			rep.SessionsUpserted++
		}
	}
}
