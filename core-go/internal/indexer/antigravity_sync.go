package indexer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// AntigravityRoot describes a local Antigravity storage root and its surface label.
type AntigravityRoot struct {
	Dir     string
	Surface string
}

// AntigravityRoots returns the local Antigravity storage roots (app, cli, ide).
// Base directory defaults to GeminiHome() (~/.gemini) unless LAP_ANTIGRAVITY_HOME is set.
func AntigravityRoots() []AntigravityRoot {
	base := strings.TrimSpace(os.Getenv("LAP_ANTIGRAVITY_HOME"))
	if base == "" {
		base = GeminiHome()
	}
	if base == "" {
		return nil
	}
	return []AntigravityRoot{
		{Dir: filepath.Join(base, "antigravity"), Surface: "app"},
		{Dir: filepath.Join(base, "antigravity-cli"), Surface: "cli"},
		{Dir: filepath.Join(base, "antigravity-ide"), Surface: "ide"},
	}
}

type antigravityTranscriptCandidate struct {
	path       string
	sessionURI string
	mtime      int64
}

func syncAntigravity(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	roots := AntigravityRoots()
	if len(roots) == 0 {
		return
	}

	seenSessions := make(map[string]struct{})
	seenTranscripts := make(map[string]struct{})
	var candidates []antigravityTranscriptCandidate

	// Phase A: Uncapped metadata discovery across all Antigravity roots.
	for _, root := range roots {
		if ctx.Err() != nil {
			return
		}
		if fi, err := os.Stat(root.Dir); err != nil || !fi.IsDir() {
			continue
		}

		dbPath := filepath.Join(root.Dir, "conversation_summaries.db")
		dbSkipped := false
		if _, err := os.Stat(dbPath); err == nil {
			dbSkipped = syncAntigravitySQLite(ctx, st, root, dbPath, opts, seenSessions, seenTranscripts, &candidates, rep)
		}

		// Fallback scan of <root>/brain/*/.system_generated/logs/transcript.jsonl
		// Watermark-accelerated on warm sync so old unchanged conversations are skipped quickly.
		brainWMID := "antigravity:brain:" + root.Surface + ":watermark"
		var brainWM int64
		if !opts.FullScan {
			if src, err := st.GetTranscriptSource(ctx, brainWMID); err == nil && src != nil {
				brainWM = src.MtimeMs
			}
		}
		cutoffBrain := brainWM - 2000
		maxBrainMtime := brainWM

		brainDir := filepath.Join(root.Dir, "brain")
		brainEntries, _ := os.ReadDir(brainDir)
		var fallbackBatch []*store.Session
		for _, entry := range brainEntries {
			if ctx.Err() != nil {
				return
			}
			if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
				continue
			}
			convID := entry.Name()
			p := filepath.Join(brainDir, convID, ".system_generated", "logs", "transcript.jsonl")
			fi, err := os.Stat(p)
			if err != nil || fi.IsDir() {
				continue
			}
			mtimeMs := fi.ModTime().UnixMilli()
			if mtimeMs > maxBrainMtime {
				maxBrainMtime = mtimeMs
			}
			if !opts.FullScan && brainWM > 0 && mtimeMs < cutoffBrain {
				continue
			}
			uri := "lap://antigravity/" + convID
			if _, ok := seenTranscripts[p]; !ok {
				seenTranscripts[p] = struct{}{}
				candidates = append(candidates, antigravityTranscriptCandidate{
					path:       p,
					sessionURI: uri,
					mtime:      fi.ModTime().UnixNano(),
				})
			}
			if _, ok := seenSessions[uri]; ok {
				continue
			}
			// If SQLite was skipped on warm sync and this conversation is already in store, skip fallback upsert.
			if dbSkipped {
				if existing, err := st.GetSession(ctx, uri); err == nil && existing != nil {
					seenSessions[uri] = struct{}{}
					continue
				}
			}
			seenSessions[uri] = struct{}{}
			caps := map[string]any{
				"surface":        root.Surface,
				"transcriptPath": p,
			}
			capsJSON := "{}"
			if b, err := json.Marshal(caps); err == nil {
				capsJSON = string(b)
			}
			fallbackBatch = append(fallbackBatch, &store.Session{
				SessionURI:       uri,
				Driver:           "antigravity",
				Ownership:        "observed",
				Status:           "stopped",
				CapabilitiesJSON: capsJSON,
				UpdatedAt:        mtimeMs,
			})
		}
		if len(fallbackBatch) > 0 {
			if err := st.UpsertSessionsBatch(ctx, fallbackBatch); err != nil {
				rep.Warnings = append(rep.Warnings, fmt.Sprintf("antigravity fallback batch upsert: %v", err))
			} else {
				rep.SessionsUpserted += len(fallbackBatch)
			}
		}
		if maxBrainMtime > brainWM {
			_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
				SourceID:    brainWMID,
				Driver:      "antigravity",
				SessionURI:  "lap://antigravity/_brain_" + root.Surface,
				SourceKind:  "watermark",
				Locator:     brainDir,
				CursorToken: strconv.FormatInt(maxBrainMtime, 10),
				MtimeMs:     maxBrainMtime,
			})
		}
	}

	// Phase B: Incremental transcript indexing, newest-first capped at effectiveMaxFiles(opts).
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].mtime != candidates[j].mtime {
			return candidates[i].mtime > candidates[j].mtime
		}
		return candidates[i].path < candidates[j].path
	})
	maxFiles := effectiveMaxFiles(opts)
	if maxFiles > 0 && len(candidates) > maxFiles {
		candidates = candidates[:maxFiles]
	}

	for _, cand := range candidates {
		if ctx.Err() != nil {
			return
		}
		syncAntigravityTranscriptFile(ctx, st, cand.path, cand.sessionURI, rep)
	}
}

func syncAntigravitySQLite(
	ctx context.Context,
	st *store.Store,
	root AntigravityRoot,
	dbPath string,
	opts SyncOptions,
	seenSessions map[string]struct{},
	seenTranscripts map[string]struct{},
	candidates *[]antigravityTranscriptCandidate,
	rep *SyncReport,
) bool {
	sigSourceID := "antigravity:sqlite:" + root.Surface + ":sig"
	sig := sqliteDBSignature(dbPath)
	if !opts.FullScan {
		if prev, err := st.GetTranscriptSource(ctx, sigSourceID); err == nil && prev != nil && prev.CursorToken == sig && prev.Locator == dbPath {
			return true
		}
	}
	rep.SourcesScanned++

	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(3000)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("antigravity sqlite open %s: %v", dbPath, err))
		return false
	}
	defer db.Close()

	// Load optional conversation_parents fallback map.
	parentMap := loadAntigravityParents(ctx, db)

	colSet, err := sqliteTableColumns(ctx, db, "conversation_summaries")
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("antigravity sqlite inspect conversation_summaries: %v", err))
		return false
	}
	if len(colSet) == 0 || !colSet["conversation_id"] {
		return false
	}

	desiredCols := []string{
		"conversation_id",
		"title",
		"preview",
		"last_modified_time",
		"workspace_uris",
		"status",
		"source",
		"project_id",
		"agent_name",
		"parent_conversation_id",
		"not_fully_idle",
		"killed",
	}
	var selectCols []string
	for _, c := range desiredCols {
		if colSet[c] {
			selectCols = append(selectCols, c)
		}
	}

	query := "SELECT " + strings.Join(selectCols, ", ") + " FROM conversation_summaries"
	if colSet["last_modified_time"] {
		query += " ORDER BY last_modified_time DESC"
	}

	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("antigravity sqlite query conversation_summaries: %v", err))
		return false
	}
	defer rows.Close()

	batch := make([]*store.Session, 0, 256)
	for rows.Next() {
		if ctx.Err() != nil {
			return false
		}
		rawVals := make([]any, len(selectCols))
		ptrs := make([]any, len(selectCols))
		for i := range rawVals {
			ptrs[i] = &rawVals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("antigravity sqlite scan row: %v", err))
			continue
		}

		rowMap := make(map[string]any, len(selectCols))
		for i, col := range selectCols {
			rowMap[col] = rawVals[i]
		}

		convID := sqliteAnyToString(rowMap["conversation_id"])
		if convID == "" {
			continue
		}
		sessionURI := "lap://antigravity/" + convID
		seenSessions[sessionURI] = struct{}{}

		cwd := extractAntigravityCwd(sqliteAnyToString(rowMap["workspace_uris"]))
		killed := sqliteAnyToBool(rowMap["killed"])
		notFullyIdle := sqliteAnyToBool(rowMap["not_fully_idle"])
		rawStatus := strings.ToUpper(strings.TrimSpace(sqliteAnyToString(rowMap["status"])))
		updatedAt := parseAntigravityTime(rowMap["last_modified_time"], time.Now().UnixMilli())
		transcriptPath := filepath.Join(root.Dir, "brain", convID, ".system_generated", "logs", "transcript.jsonl")

		status, ownership := resolveAntigravityStatusAndOwnership(root.Surface, rawStatus, killed, notFullyIdle, updatedAt, transcriptPath, time.Now().UnixMilli())

		parentID := sqliteAnyToString(rowMap["parent_conversation_id"])
		if parentID == "" {
			parentID = parentMap[convID]
		}

		if fi, err := os.Stat(transcriptPath); err == nil && !fi.IsDir() {
			if _, ok := seenTranscripts[transcriptPath]; !ok {
				seenTranscripts[transcriptPath] = struct{}{}
				*candidates = append(*candidates, antigravityTranscriptCandidate{
					path:       transcriptPath,
					sessionURI: sessionURI,
					mtime:      fi.ModTime().UnixNano(),
				})
			}
		}

		caps := map[string]any{
			"surface":        root.Surface,
			"transcriptPath": transcriptPath,
		}
		if v := sqliteAnyToString(rowMap["title"]); v != "" {
			caps["title"] = v
		}
		if v := sqliteAnyToString(rowMap["preview"]); v != "" {
			caps["preview"] = truncateSnippet(v, 512)
		}
		if v := sqliteAnyToString(rowMap["source"]); v != "" {
			caps["source"] = v
		}
		if v := sqliteAnyToString(rowMap["project_id"]); v != "" {
			caps["projectId"] = v
		}
		if v := sqliteAnyToString(rowMap["agent_name"]); v != "" {
			caps["agentName"] = v
		}
		if parentID != "" {
			caps["isSubagent"] = true
			caps["parentUri"] = "lap://antigravity/" + parentID
		}

		capsJSON := "{}"
		if b, err := json.Marshal(caps); err == nil {
			capsJSON = string(b)
		}

		batch = append(batch, &store.Session{
			SessionURI:       sessionURI,
			Driver:           "antigravity",
			Ownership:        ownership,
			Cwd:              cwd,
			Status:           status,
			CapabilitiesJSON: capsJSON,
			UpdatedAt:        updatedAt,
		})
	}

	if len(batch) > 0 {
		if err := st.UpsertSessionsBatch(ctx, batch); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("antigravity sqlite batch upsert: %v", err))
		} else {
			rep.SessionsUpserted += len(batch)
		}
	}
	_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID:    sigSourceID,
		Driver:      "antigravity",
		SessionURI:  "lap://antigravity/_sqlite_" + root.Surface,
		SourceKind:  "sqlite_sig",
		Locator:     dbPath,
		CursorToken: sig,
		MtimeMs:     time.Now().UnixMilli(),
	})
	return false
}

func loadAntigravityParents(ctx context.Context, db *sql.DB) map[string]string {
	out := map[string]string{}
	cols, err := sqliteTableColumns(ctx, db, "conversation_parents")
	if err != nil || !cols["conversation_id"] || !cols["parent_id"] {
		return out
	}
	rows, err := db.QueryContext(ctx, "SELECT conversation_id, parent_id FROM conversation_parents")
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var cid, pid string
		if rows.Scan(&cid, &pid) == nil {
			cid = strings.TrimSpace(cid)
			pid = strings.TrimSpace(pid)
			if cid != "" && pid != "" {
				out[cid] = pid
			}
		}
	}
	return out
}

func syncAntigravityTranscriptFile(ctx context.Context, st *store.Store, filePath, sessionURI string, rep *SyncReport) {
	rep.SourcesScanned++
	sourceID := "antigravity:jsonl:" + filePath

	existingSrc, err := st.GetTranscriptSource(ctx, sourceID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("antigravity get source %s: %v", filePath, err))
		return
	}
	startOffset := parseOffsetCursor(existingSrc)

	lines, newOffset, mtimeMs, err := readJSONLLinesIncremental(filePath, startOffset)
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("antigravity read jsonl %s: %v", filePath, err))
		return
	}
	if len(lines) == 0 && existingSrc != nil && newOffset == startOffset {
		return
	}

	if sessionURI == "" {
		if existingSrc != nil && strings.HasPrefix(existingSrc.SessionURI, "lap://antigravity/") {
			sessionURI = existingSrc.SessionURI
		} else if convID := antigravityConvIDFromTranscriptPath(filePath); convID != "" {
			sessionURI = "lap://antigravity/" + convID
		}
	}
	if sessionURI == "" {
		return
	}

	type parsedEvent struct {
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
	var events []parsedEvent

	for _, ln := range lines {
		var obj map[string]any
		if err := json.Unmarshal(ln.Data, &obj); err != nil {
			continue
		}
		evType := strings.ToUpper(stringFromMap(obj, "type"))
		ts := parseAntigravityTime(obj["created_at"], mtimeMs)
		turnID := antigravityTurnID(obj)

		switch evType {
		case "USER_INPUT":
			text := stringFromMap(obj, "content")
			if text != "" {
				events = append(events, parsedEvent{
					turnID:    turnID,
					role:      "user",
					kind:      "message",
					text:      truncateSnippet(text, maxSnippetBytes),
					rawOffset: ln.RawOffset,
					rawLen:    ln.RawLen,
					createdAt: ts,
				})
			}

		case "PLANNER_RESPONSE":
			if content := stringFromMap(obj, "content"); content != "" {
				events = append(events, parsedEvent{
					turnID:    turnID,
					role:      "assistant",
					kind:      "message",
					text:      truncateSnippet(content, maxSnippetBytes),
					rawOffset: ln.RawOffset,
					rawLen:    ln.RawLen,
					createdAt: ts,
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
						events = append(events, parsedEvent{
							turnID:       turnID,
							role:         "assistant",
							kind:         "tool_call",
							toolName:     toolName,
							filesTouched: files,
							text:         truncateSnippet(snippet, maxSnippetBytes),
							rawOffset:    ln.RawOffset,
							rawLen:       ln.RawLen,
							createdAt:    ts,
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
				events = append(events, parsedEvent{
					turnID:    turnID,
					role:      "tool",
					kind:      kind,
					text:      truncateSnippet(text, maxSnippetBytes),
					rawOffset: ln.RawOffset,
					rawLen:    ln.RawLen,
					createdAt: ts,
				})
			}
		}
	}

	if len(events) > 0 {
		seq, err := st.NextTranscriptSeq(ctx, sessionURI)
		if err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("antigravity next seq %s: %v", sessionURI, err))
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
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("antigravity insert events %s: %v", sessionURI, err))
		} else {
			rep.EventsIndexed += len(batch)
		}
	}

	if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID:    sourceID,
		Driver:      "antigravity",
		SessionURI:  sessionURI,
		SourceKind:  "jsonl",
		Locator:     filePath,
		CursorToken: strconv.FormatInt(newOffset, 10),
		MtimeMs:     mtimeMs,
	}); err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("antigravity upsert source %s: %v", filePath, err))
	}
}

func antigravityConvIDFromTranscriptPath(p string) string {
	// Expected layout: <root>/brain/<conv-id>/.system_generated/logs/transcript.jsonl
	logsDir := filepath.Dir(p)
	sysGenDir := filepath.Dir(logsDir)
	convDir := filepath.Dir(sysGenDir)
	base := filepath.Base(convDir)
	if base == "" || base == "." || base == "/" || base == "brain" {
		return ""
	}
	return base
}

func antigravityTurnID(obj map[string]any) string {
	if v, ok := obj["step_index"]; ok && v != nil {
		switch n := v.(type) {
		case float64:
			return fmt.Sprintf("step-%d", int64(n))
		case int64:
			return fmt.Sprintf("step-%d", n)
		case json.Number:
			if i, err := n.Int64(); err == nil {
				return fmt.Sprintf("step-%d", i)
			}
		}
	}
	return stringFromMap(obj, "turn_id", "id")
}

func extractAntigravityCwd(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var uris []string
	if strings.HasPrefix(raw, "[") {
		_ = json.Unmarshal([]byte(raw), &uris)
	}
	if len(uris) == 0 {
		for _, part := range strings.FieldsFunc(raw, func(r rune) bool {
			return r == ',' || r == ' ' || r == '\n' || r == '\t'
		}) {
			part = strings.Trim(part, `"'[]`)
			if part != "" {
				uris = append(uris, part)
			}
		}
	}
	for _, u := range uris {
		u = strings.TrimSpace(u)
		if !strings.HasPrefix(u, "file://") {
			continue
		}
		parsed, err := url.Parse(u)
		if err != nil {
			continue
		}
		if parsed.Path != "" {
			if unescaped, err := url.PathUnescape(parsed.Path); err == nil && unescaped != "" {
				return unescaped
			}
			return parsed.Path
		}
	}
	return ""
}

func extractAntigravityFiles(m map[string]any) []string {
	if len(m) == 0 {
		return nil
	}
	out := extractFilesFromMap(m)
	for k, v := range m {
		kl := strings.ToLower(strings.TrimSpace(k))
		switch kl {
		case "path", "file_path", "filepath", "target_file", "targetfile", "absolutepath", "absolute_path", "filename", "notebook_path":
			if s, ok := v.(string); ok {
				if cleaned := unquoteAntigravityArg(s); cleaned != "" {
					out = append(out, cleaned)
				}
			}
		}
	}
	return out
}

func unquoteAntigravityArg(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		if u, err := strconv.Unquote(s); err == nil {
			return strings.TrimSpace(u)
		}
	}
	return s
}

func sqliteAnyToBool(v any) bool {
	switch t := v.(type) {
	case nil:
		return false
	case bool:
		return t
	case int64:
		return t != 0
	case int:
		return t != 0
	case float64:
		return t != 0
	case string:
		s := strings.ToLower(strings.TrimSpace(t))
		return s == "1" || s == "true" || s == "t" || s == "yes"
	case []byte:
		s := strings.ToLower(strings.TrimSpace(string(t)))
		return s == "1" || s == "true" || s == "t" || s == "yes"
	}
	return false
}

func parseAntigravityTime(v any, fallback int64) int64 {
	if fallback == 0 {
		fallback = time.Now().UnixMilli()
	}
	switch t := v.(type) {
	case time.Time:
		if !t.IsZero() {
			return t.UnixMilli()
		}
		return fallback
	case []byte:
		return parseAntigravityTime(string(t), fallback)
	case string:
		s := strings.TrimSpace(t)
		if s == "" {
			return fallback
		}
		layouts := []string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02 15:04:05.999999999-07:00",
			"2006-01-02 15:04:05-07:00",
			"2006-01-02 15:04:05.999999999Z07:00",
			"2006-01-02 15:04:05.999999999",
			"2006-01-02 15:04:05",
		}
		for _, layout := range layouts {
			if parsed, err := time.Parse(layout, s); err == nil && !parsed.IsZero() && parsed.Year() > 1970 {
				return parsed.UnixMilli()
			}
		}
		if n, err := strconv.ParseInt(s, 10, 64); err == nil && n > 0 {
			return normalizeEpochMs(n)
		}
		return fallback
	default:
		return parseTimestampMs(v, fallback)
	}
}

// resolveAntigravityStatusAndOwnership derives accurate status and ownership for Antigravity
// App/IDE/CLI sessions. Desktop App/IDE conversations live in isolated GUI stores (not resumable
// by headless `agy` CLI) so their ownership is always "observed". Furthermore, Antigravity App's
// SQLite `not_fully_idle=1` / `CASCADE_RUN_STATUS_RUNNING` can remain set after a turn completes
// (e.g. while idle subagents remain loaded), so we inspect the last 16 KiB of transcript.jsonl
// and recency to distinguish genuinely running turns from idle open App conversations.
func resolveAntigravityStatusAndOwnership(surface, rawStatus string, killed, notFullyIdle bool, updatedAtMs int64, transcriptPath string, nowMs int64) (status, ownership string) {
	ownership = "observed"
	if killed {
		return "stopped", ownership
	}
	isReportedActive := notFullyIdle || strings.Contains(rawStatus, "RUNNING")
	if !isReportedActive {
		return "stopped", ownership
	}
	if strings.EqualFold(strings.TrimSpace(surface), "cli") {
		ownership = "attached"
	}

	evType, hasToolCalls, mtimeMs, ok := inspectAntigravityTranscriptTail(transcriptPath)
	latestActivity := updatedAtMs
	if ok && mtimeMs > latestActivity {
		latestActivity = mtimeMs
	}
	ageMs := nowMs - latestActivity
	if ageMs < 0 {
		ageMs = 0
	}

	// If the final transcript entry is a terminal assistant reply with no pending tool calls
	// and it has been quiet for > 3s, the conversation is idle waiting for user input.
	if ok && evType == "PLANNER_RESPONSE" && !hasToolCalls && (nowMs-mtimeMs) > 3000 {
		return "idle", ownership
	}
	// If no SQLite or transcript activity has occurred for > 90s, treat as idle rather than running.
	if latestActivity > 0 && ageMs > 90_000 {
		return "idle", ownership
	}
	return "running", ownership
}

func inspectAntigravityTranscriptTail(filePath string) (lastType string, hasToolCalls bool, mtimeMs int64, ok bool) {
	if strings.TrimSpace(filePath) == "" {
		return "", false, 0, false
	}
	f, err := os.Open(filePath)
	if err != nil {
		return "", false, 0, false
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || fi.IsDir() || fi.Size() == 0 {
		return "", false, 0, false
	}
	mtimeMs = fi.ModTime().UnixMilli()

	const tailBytes int64 = 16384
	start := int64(0)
	if fi.Size() > tailBytes {
		start = fi.Size() - tailBytes
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return "", false, mtimeMs, false
	}
	buf, err := io.ReadAll(f)
	if err != nil || len(buf) == 0 {
		return "", false, mtimeMs, false
	}
	lines := strings.Split(strings.TrimSpace(string(buf)), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" || !strings.HasPrefix(line, "{") {
			continue
		}
		var obj map[string]any
		if json.Unmarshal([]byte(line), &obj) != nil {
			continue
		}
		t := strings.ToUpper(stringFromMap(obj, "type"))
		if t == "" {
			continue
		}
		tcs, _ := obj["tool_calls"].([]any)
		return t, len(tcs) > 0, mtimeMs, true
	}
	return "", false, mtimeMs, false
}
