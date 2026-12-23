package indexer

import (
	"context"
	"database/sql"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strconv"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// GrokBotAppSupport returns the Grok Bot desktop application support directory
// ($LAP_GROKBOT_APP_SUPPORT else platform default).
func GrokBotAppSupport() string {
	if v := strings.TrimSpace(os.Getenv("LAP_GROKBOT_APP_SUPPORT")); v != "" {
		return filepath.Clean(v)
	}
	if strings.TrimSpace(os.Getenv("LAP_HOME")) != "" {
		return ""
	}
	home := userHome()
	if home == "" {
		return ""
	}
	switch goruntime.GOOS {
	case "darwin":
		return filepath.Join(home, "Library", "Application Support", "Grok Bot")
	case "windows":
		if appData := strings.TrimSpace(os.Getenv("APPDATA")); appData != "" {
			return filepath.Join(appData, "Grok Bot")
		}
		return filepath.Join(home, "AppData", "Roaming", "Grok Bot")
	default:
		return filepath.Join(home, ".config", "Grok Bot")
	}
}

// GrokBotHome returns the Grok Bot local runtime directory ($LAP_GROKBOT_HOME else ~/.grokbot).
func GrokBotHome() string {
	if v := strings.TrimSpace(os.Getenv("LAP_GROKBOT_HOME")); v != "" {
		return filepath.Clean(v)
	}
	if strings.TrimSpace(os.Getenv("LAP_HOME")) != "" {
		return ""
	}
	home := userHome()
	if home == "" {
		return ""
	}
	return filepath.Join(home, ".grokbot")
}

// decodeGrokBotSliceKey decodes a base32-encoded sand-client-persistence *.blob stem.
func decodeGrokBotSliceKey(filename string) (string, bool) {
	if !strings.HasSuffix(strings.ToLower(filename), ".blob") {
		return "", false
	}
	stem := strings.TrimSuffix(filename, filepath.Ext(filename))
	if stem == "" {
		return "", false
	}
	upper := strings.ToUpper(stem)
	if rem := len(upper) % 8; rem != 0 {
		upper += strings.Repeat("=", 8-rem)
	}
	decoded, err := base32.StdEncoding.DecodeString(upper)
	if err != nil || len(decoded) == 0 {
		return "", false
	}
	return string(decoded), true
}

func isGrokBotDesktopAlive(appSupport string) bool {
	if strings.TrimSpace(appSupport) == "" {
		return false
	}
	data, err := os.ReadFile(filepath.Join(appSupport, "desktop-status.json"))
	if err != nil || len(data) == 0 {
		return false
	}
	var st struct {
		PID int `json:"pid"`
	}
	if json.Unmarshal(data, &st) != nil || st.PID <= 0 {
		return false
	}
	return store.IsPIDAlive(st.PID)
}

func syncGrokBot(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	appSupport := GrokBotAppSupport()
	if appSupport == "" {
		return
	}
	persistDir := filepath.Join(appSupport, "sand-client-persistence")
	entries, err := os.ReadDir(persistDir)
	if err != nil {
		return
	}

	appAlive := isGrokBotDesktopAlive(appSupport)

	var rosterPaths []string
	var selectionPaths []string
	replicaByAgent := map[string]string{}

	// Strict security allowlist: ONLY inspect base32-decoded slice keys for
	// roster.last-roster, selection.last-agent, and transcript.replicas.<agentId>.
	// Never open sand-secrets.json, credentials, or any other blob files.
	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		sliceKey, ok := decodeGrokBotSliceKey(name)
		if !ok {
			continue
		}
		fullPath := filepath.Join(persistDir, name)
		switch {
		case strings.HasSuffix(sliceKey, ".roster.last-roster"):
			rosterPaths = append(rosterPaths, fullPath)
		case strings.HasSuffix(sliceKey, ".selection.last-agent"):
			selectionPaths = append(selectionPaths, fullPath)
		default:
			if idx := strings.Index(sliceKey, ".transcript.replicas."); idx >= 0 {
				agentID := strings.TrimSpace(sliceKey[idx+len(".transcript.replicas."):])
				if agentID != "" {
					replicaByAgent[agentID] = fullPath
				}
			}
		}
	}

	selectedAgentID := ""
	for _, sp := range selectionPaths {
		data, rErr := os.ReadFile(sp)
		if rErr != nil || len(data) == 0 {
			continue
		}
		var env struct {
			Value struct {
				AgentID string `json:"agentId"`
			} `json:"value"`
		}
		if json.Unmarshal(data, &env) == nil && strings.TrimSpace(env.Value.AgentID) != "" {
			selectedAgentID = strings.TrimSpace(env.Value.AgentID)
			break
		}
	}

	for _, rp := range rosterPaths {
		if ctx.Err() != nil {
			return
		}
		syncGrokBotRosterBlob(ctx, st, rp, appAlive, selectedAgentID, replicaByAgent, rep)
	}

	for agentID, blobPath := range replicaByAgent {
		if ctx.Err() != nil {
			return
		}
		syncGrokBotTranscriptReplica(ctx, st, agentID, blobPath, opts, rep)
	}
}

func syncGrokBotRosterBlob(ctx context.Context, st *store.Store, blobPath string, appAlive bool, selectedAgentID string, replicaByAgent map[string]string, rep *SyncReport) {
	fi, err := os.Stat(blobPath)
	if err != nil || fi.IsDir() {
		return
	}
	data, err := os.ReadFile(blobPath)
	if err != nil || len(data) == 0 {
		return
	}
	rep.SourcesScanned++

	var env struct {
		Value struct {
			Rows []struct {
				ID                   string `json:"id"`
				Name                 string `json:"name"`
				Title                string `json:"title"`
				Description          string `json:"description"`
				Path                 string `json:"path"`
				CreatedAt            any    `json:"createdAt"`
				UpdatedAt            any    `json:"updatedAt"`
				LastActivityAt       any    `json:"lastActivityAt"`
				LocalActivityAt      any    `json:"localActivityAt"`
				AwaitingUserResponse any    `json:"awaitingUserResponse"`
				Harness              string `json:"harness"`
				Origin               string `json:"origin"`
				IsRemovedFromSidebar bool   `json:"isRemovedFromSidebar"`
			} `json:"rows"`
		} `json:"value"`
	}
	if err := json.Unmarshal(data, &env); err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("grok-bot parse roster %s: %v", blobPath, err))
		return
	}

	mtimeMs := fi.ModTime().UnixMilli()
	for _, row := range env.Value.Rows {
		id := strings.TrimSpace(row.ID)
		if id == "" {
			continue
		}
		uri := "lap://grok-bot/" + id

		awaiting := false
		if b, ok := row.AwaitingUserResponse.(bool); ok && b {
			awaiting = true
		} else if s, ok := row.AwaitingUserResponse.(string); ok && strings.TrimSpace(s) != "" {
			awaiting = true
		}

		status := "stopped"
		lifecycleState := "terminal"
		if appAlive {
			if awaiting {
				status = "blocked"
				lifecycleState = "running"
			} else if id == selectedAgentID {
				status = "idle"
				lifecycleState = "idle"
			}
		}

		updatedAt := parseTimestampMs(row.LastActivityAt, 0)
		if v := parseTimestampMs(row.LocalActivityAt, 0); v > updatedAt {
			updatedAt = v
		}
		if v := parseTimestampMs(row.UpdatedAt, 0); v > updatedAt {
			updatedAt = v
		}
		if v := parseTimestampMs(row.CreatedAt, 0); v > updatedAt {
			updatedAt = v
		}
		if updatedAt == 0 {
			updatedAt = mtimeMs
		}

		caps := map[string]any{
			"surface":        "desktop",
			"lifecycleState": lifecycleState,
			"statusSource":   "grokbot_client_replica",
		}
		if t := firstNonEmpty(row.Title, row.Name); t != "" {
			caps["title"] = t
		}
		if d := strings.TrimSpace(row.Description); d != "" {
			caps["preview"] = truncateSnippet(d, 512)
		}
		if h := strings.TrimSpace(row.Harness); h != "" {
			caps["harness"] = h
		}
		if o := strings.TrimSpace(row.Origin); o != "" {
			caps["origin"] = o
		}
		if rp, ok := replicaByAgent[id]; ok && rp != "" {
			caps["transcriptPath"] = rp
		}
		if row.IsRemovedFromSidebar {
			caps["archived"] = true
		}

		sess := &store.Session{
			SessionURI:       uri,
			Driver:           "grok-bot",
			Path:             strings.TrimSpace(row.Path),
			Ownership:        "observed",
			Status:           status,
			CapabilitiesJSON: marshalCapsMap(caps),
			UpdatedAt:        updatedAt,
		}
		if upserted, uErr := upsertSessionPreserving(ctx, st, sess, true); uErr != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("grok-bot upsert roster session %s: %v", uri, uErr))
		} else if upserted {
			rep.SessionsUpserted++
		}
	}
}

func parseGrokBotReplicaCursor(src *store.TranscriptSource) (size int64, mtimeMs int64, indexedCount int) {
	if src == nil || strings.TrimSpace(src.CursorToken) == "" {
		return 0, 0, 0
	}
	parts := strings.Split(strings.TrimSpace(src.CursorToken), ":")
	if len(parts) != 3 {
		return 0, 0, 0
	}
	sz, err1 := strconv.ParseInt(parts[0], 10, 64)
	mt, err2 := strconv.ParseInt(parts[1], 10, 64)
	cnt, err3 := strconv.Atoi(parts[2])
	if err1 != nil || err2 != nil || err3 != nil {
		return 0, 0, 0
	}
	return sz, mt, cnt
}

func syncGrokBotTranscriptReplica(ctx context.Context, st *store.Store, agentID, blobPath string, opts SyncOptions, rep *SyncReport) {
	fi, err := os.Stat(blobPath)
	if err != nil || fi.IsDir() {
		return
	}
	size := fi.Size()
	mtimeMs := fi.ModTime().UnixMilli()
	sourceID := "grok-bot:replica:" + blobPath

	existingSrc, err := st.GetTranscriptSource(ctx, sourceID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("grok-bot get source %s: %v", blobPath, err))
		return
	}
	prevSize, prevMtime, prevCount := parseGrokBotReplicaCursor(existingSrc)
	if !opts.FullScan && existingSrc != nil && prevSize == size && prevMtime == mtimeMs {
		return
	}

	data, err := readBoundedWholeFile(ctx, blobPath, maxWholeFileHydrateBytes)
	if err != nil {
		if !os.IsNotExist(err) {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("grok-bot read replica %s: %v", blobPath, err))
		}
		return
	}
	if len(data) == 0 {
		return
	}
	rep.SourcesScanned++

	var env struct {
		Value struct {
			PersistedAt any              `json:"persistedAt"`
			Entries     []map[string]any `json:"entries"`
		} `json:"value"`
	}
	if parseErr := json.Unmarshal(data, &env); parseErr != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("grok-bot parse replica %s: %v", blobPath, parseErr))
		return
	}
	totalEntries := len(env.Value.Entries)

	sessionURI := "lap://grok-bot/" + agentID
	existingSess, _ := st.GetSession(ctx, sessionURI)
	if existingSess == nil {
		caps := map[string]any{
			"surface":        "desktop",
			"transcriptPath": blobPath,
			"lifecycleState": "terminal",
			"statusSource":   "grokbot_client_replica",
		}
		sess := &store.Session{
			SessionURI:       sessionURI,
			Driver:           "grok-bot",
			Ownership:        "observed",
			Status:           "stopped",
			CapabilitiesJSON: marshalCapsMap(caps),
			UpdatedAt:        parseTimestampMs(env.Value.PersistedAt, mtimeMs),
		}
		if upserted, uErr := upsertSessionPreserving(ctx, st, sess, false); uErr != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("grok-bot upsert replica session %s: %v", sessionURI, uErr))
		} else if upserted {
			rep.SessionsUpserted++
		}
	}

	startIdx := prevCount
	if opts.FullScan || startIdx < 0 || startIdx > totalEntries {
		if existingSrc != nil && prevCount > 0 {
			_ = st.PurgeSessionTranscriptEventsByRawSubstr(ctx, sessionURI, blobPath)
		}
		startIdx = 0
	}

	events, evTimes := extractGrokBotReplicaEntries(env.Value.Entries, mtimeMs, startIdx, maxSnippetBytes)

	if len(events) > 0 {
		seq, sErr := st.NextTranscriptSeq(ctx, sessionURI)
		if sErr != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("grok-bot next seq %s: %v", sessionURI, sErr))
			return
		}
		batch := make([]*store.TranscriptEvent, 0, len(events))
		for i, pe := range events {
			batch = append(batch, &store.TranscriptEvent{
				SessionURI:  sessionURI,
				TurnID:      pe.TurnID,
				Seq:         seq,
				Role:        pe.Role,
				Kind:        pe.Kind,
				TextSnippet: pe.Text,
				RawFile:     blobPath,
				RawOffset:   0,
				RawLen:      0,
				CreatedAt:   evTimes[i],
			})
			seq++
		}
		if err := st.InsertTranscriptEventsBatch(ctx, batch); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("grok-bot insert events %s: %v", sessionURI, err))
			return
		}
		rep.EventsIndexed += len(batch)
	}

	_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID:    sourceID,
		Driver:      "grok-bot",
		SessionURI:  sessionURI,
		SourceKind:  "api",
		Locator:     blobPath,
		CursorToken: fmt.Sprintf("%d:%d:%d", size, mtimeMs, totalEntries),
		MtimeMs:     mtimeMs,
	})
}

func parseGrokBotReplicaEvents(data []byte, mtimeMs int64, maxBytes int) ([]ParsedDiskEvent, []int64, int, error) {
	return parseGrokBotReplicaEventsFrom(data, mtimeMs, 0, maxBytes)
}

func parseGrokBotReplicaEventsFrom(data []byte, mtimeMs int64, startIdx, maxBytes int) ([]ParsedDiskEvent, []int64, int, error) {
	var env struct {
		Value struct {
			Entries []map[string]any `json:"entries"`
		} `json:"value"`
	}
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, nil, 0, err
	}
	events, timestamps := extractGrokBotReplicaEntries(env.Value.Entries, mtimeMs, startIdx, maxBytes)
	return events, timestamps, len(env.Value.Entries), nil
}

func extractGrokBotReplicaEntries(entries []map[string]any, mtimeMs int64, startIdx, maxBytes int) ([]ParsedDiskEvent, []int64) {
	totalEntries := len(entries)
	if startIdx < 0 {
		startIdx = 0
	}
	var events []ParsedDiskEvent
	var timestamps []int64
	for i := startIdx; i < totalEntries; i++ {
		entry := entries[i]
		kindRaw := strings.ToLower(stringFromMap(entry, "kind"))
		ts := parseTimestampMs(entry["timestampMs"], mtimeMs)
		turnID := stringFromMap(entry, "requestId", "id")

		switch kindRaw {
		case "message":
			role := normalizeRole(stringFromMap(entry, "role"), "user")
			text := stringFromMap(entry, "content", "richText")
			if text == "" {
				continue
			}
			events = append(events, ParsedDiskEvent{
				TurnID: turnID,
				Role:   role,
				Kind:   "message",
				Text:   truncateSnippet(text, maxBytes),
			})
			timestamps = append(timestamps, ts)
		case "send-message":
			var text string
			if msgObj, ok := entry["message"].(map[string]any); ok {
				text = stringFromMap(msgObj, "content", "text")
			}
			if text == "" {
				text = stringFromMap(entry, "content")
			}
			if text == "" {
				continue
			}
			events = append(events, ParsedDiskEvent{
				TurnID: turnID,
				Role:   "assistant",
				Kind:   "message",
				Text:   truncateSnippet(text, maxBytes),
			})
			timestamps = append(timestamps, ts)
		case "event":
			if evObj, ok := entry["event"].(map[string]any); ok {
				evType := stringFromMap(evObj, "type")
				from := stringFromMap(evObj, "from")
				to := stringFromMap(evObj, "to")
				text := strings.TrimSpace(evType)
				if from != "" || to != "" {
					text = strings.TrimSpace(fmt.Sprintf("%s (%s -> %s)", evType, from, to))
				}
				if text != "" {
					events = append(events, ParsedDiskEvent{
						TurnID: turnID,
						Role:   "system",
						Kind:   "message",
						Text:   truncateSnippet(text, maxBytes),
					})
					timestamps = append(timestamps, ts)
				}
			}
		}
	}
	return events, timestamps
}
