package indexer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func syncGemini(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	home := GeminiHome()
	if home == "" {
		return
	}

	pattern := filepath.Join(home, "tmp", "*", "chats", "*.json")
	matches, err := filepath.Glob(pattern)
	if err != nil || len(matches) == 0 {
		return
	}

	type fileEntry struct {
		path  string
		mtime int64
	}
	entries := make([]fileEntry, 0, len(matches))
	for _, p := range matches {
		fi, err := os.Stat(p)
		if err != nil || fi.IsDir() {
			continue
		}
		entries = append(entries, fileEntry{path: p, mtime: fi.ModTime().UnixMilli()})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].mtime != entries[j].mtime {
			return entries[i].mtime > entries[j].mtime
		}
		return entries[i].path < entries[j].path
	})
	maxFiles := effectiveMaxFiles(opts)
	if maxFiles > 0 && len(entries) > maxFiles {
		entries = entries[:maxFiles]
	}

	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		syncGeminiChatFile(ctx, st, entry.path, entry.mtime, rep)
	}
}

func syncGeminiChatFile(ctx context.Context, st *store.Store, filePath string, mtimeMs int64, rep *SyncReport) {
	rep.SourcesScanned++
	sourceID := "gemini-cli:json:" + filePath

	existingSrc, err := st.GetTranscriptSource(ctx, sourceID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("gemini get source %s: %v", filePath, err))
		return
	}
	if existingSrc != nil && existingSrc.MtimeMs >= mtimeMs {
		return
	}

	data, err := readBoundedWholeFile(ctx, filePath, maxWholeFileHydrateBytes)
	if err != nil {
		if !os.IsNotExist(err) {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("gemini read %s: %v", filePath, err))
		}
		return
	}

	sessionID, cwd, parsedEvents, evTimes, parseErr := parseGeminiChatDocument(filePath, data, mtimeMs, maxSnippetBytes)
	if parseErr != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("gemini parse %s: %v", filePath, parseErr))
		return
	}
	sessionURI := "lap://gemini-cli/" + sessionID

	existingSess, _ := st.GetSession(ctx, sessionURI)
	caps := map[string]any{}
	if existingSess != nil && existingSess.CapabilitiesJSON != "" && existingSess.CapabilitiesJSON != "{}" {
		caps = parseCapsMap(existingSess.CapabilitiesJSON)
	}
	caps["transcriptPath"] = filePath
	if _, hasLS := caps["lifecycleState"]; !hasLS {
		caps["lifecycleState"] = "terminal"
	}
	if _, hasSS := caps["statusSource"]; !hasSS {
		caps["statusSource"] = "gemini_chat_json"
	}
	sess := &store.Session{
		SessionURI:       sessionURI,
		Driver:           "gemini-cli",
		Ownership:        "observed",
		Cwd:              cwd,
		Status:           "stopped",
		CapabilitiesJSON: marshalCapsMap(caps),
		UpdatedAt:        mtimeMs,
	}
	if upserted, err := upsertSessionPreserving(ctx, st, sess, false); err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("gemini upsert session %s: %v", sessionURI, err))
	} else if upserted && existingSess == nil {
		rep.SessionsUpserted++
	}

	// Avoid duplicate inserts when a JSON chat file is rewritten with additional messages.
	existingEvents, err := st.ListTranscriptEvents(ctx, sessionURI)
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("gemini list events %s: %v", sessionURI, err))
		return
	}
	alreadyIndexed := len(existingEvents)
	seq, err := st.NextTranscriptSeq(ctx, sessionURI)
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("gemini next seq %s: %v", sessionURI, err))
		return
	}

	rawLen := int64(len(data))
	var batch []*store.TranscriptEvent
	for i, pe := range parsedEvents {
		if i < alreadyIndexed {
			continue
		}
		batch = append(batch, &store.TranscriptEvent{
			SessionURI:  sessionURI,
			TurnID:      pe.TurnID,
			Seq:         seq,
			Role:        pe.Role,
			Kind:        pe.Kind,
			TextSnippet: pe.Text,
			RawFile:     filePath,
			RawOffset:   0,
			RawLen:      rawLen,
			CreatedAt:   evTimes[i],
		})
		seq++
	}
	if len(batch) > 0 {
		if err := st.InsertTranscriptEventsBatch(ctx, batch); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("gemini insert events %s: %v", sessionURI, err))
			return
		}
		rep.EventsIndexed += len(batch)
	}

	if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID:    sourceID,
		Driver:      "gemini-cli",
		SessionURI:  sessionURI,
		SourceKind:  "json",
		Locator:     filePath,
		CursorToken: strconv.FormatInt(mtimeMs, 10),
		MtimeMs:     mtimeMs,
	}); err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("gemini upsert source %s: %v", filePath, err))
	}
}

func parseGeminiChatDocument(filePath string, data []byte, mtimeMs int64, maxBytes int) (sessionID, cwd string, events []ParsedDiskEvent, timestamps []int64, err error) {
	var rawMsgs []map[string]any
	var doc map[string]any
	if err1 := json.Unmarshal(data, &doc); err1 == nil {
		sessionID = stringFromMap(doc, "sessionId", "session_id", "id")
		cwd = stringFromMap(doc, "cwd", "projectPath", "workingDirectory")
		if arr, ok := doc["messages"].([]any); ok {
			for _, elem := range arr {
				if m, ok := elem.(map[string]any); ok {
					rawMsgs = append(rawMsgs, m)
				}
			}
		}
	} else {
		var arr []map[string]any
		if err2 := json.Unmarshal(data, &arr); err2 != nil {
			return "", "", nil, nil, err1
		}
		rawMsgs = arr
	}
	if sessionID == "" {
		sessionID = deriveSessionIDFromFilename(filePath)
	}
	for _, m := range rawMsgs {
		roleRaw := stringFromMap(m, "role", "type")
		role := normalizeRole(roleRaw, "assistant")
		kind := "message"
		if strings.EqualFold(roleRaw, "error") {
			kind = "error"
			role = "system"
		}
		text := extractGeminiContent(m["content"])
		if text == "" {
			text = stringFromMap(m, "text", "message")
		}
		if text == "" {
			continue
		}
		events = append(events, ParsedDiskEvent{
			TurnID: stringFromMap(m, "id", "turnId"),
			Role:   role,
			Kind:   kind,
			Text:   truncateSnippet(text, maxBytes),
		})
		timestamps = append(timestamps, parseTimestampMs(m["timestamp"], mtimeMs))
	}
	return sessionID, cwd, events, timestamps, nil
}

func extractGeminiContent(v any) string {
	switch c := v.(type) {
	case string:
		return strings.TrimSpace(c)
	case []any:
		var parts []string
		for _, elem := range c {
			switch item := elem.(type) {
			case string:
				if strings.TrimSpace(item) != "" {
					parts = append(parts, strings.TrimSpace(item))
				}
			case map[string]any:
				if t := stringFromMap(item, "text", "content"); t != "" {
					parts = append(parts, t)
				}
			}
		}
		return strings.Join(parts, "\n")
	case map[string]any:
		return stringFromMap(c, "text", "content")
	}
	return ""
}
