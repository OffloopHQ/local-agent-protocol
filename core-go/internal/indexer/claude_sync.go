package indexer

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func syncClaude(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	if !LiveCLIProbesDisabled() {
		syncClaudeLiveAgents(ctx, st, opts, rep)
	}

	maxFiles := effectiveMaxFiles(opts)
	if home := ClaudeHome(); home != "" {
		syncClaudeProjectJSONL(ctx, st, home, opts, maxFiles, rep)
	}

	if appSupport := ClaudeAppSupport(); appSupport != "" {
		syncClaudeDesktopMetadata(ctx, st, appSupport, "claude-code", "lap://claude-code/", "claude-code-sessions", "claude-desktop:watermark", opts, rep)
		syncClaudeDesktopMetadata(ctx, st, appSupport, "claude-cowork", "lap://claude-cowork/", "local-agent-mode-sessions", "claude-cowork-meta:watermark", opts, rep)
		syncClaudeCoworkJSONL(ctx, st, appSupport, opts, maxFiles, rep)
	}
}

func syncClaudeLiveAgents(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	const liveWatermarkID = "claude:live:watermark"
	nowMs := time.Now().UnixMilli()
	if !opts.FullScan {
		if src, err := st.GetTranscriptSource(ctx, liveWatermarkID); err == nil && src != nil {
			if nowMs-src.MtimeMs < 30_000 {
				return
			}
		}
	}
	// Record watermark before/after probe so a slow/missing `claude` binary is throttled for 30s.
	defer func() {
		_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID:    liveWatermarkID,
			Driver:      "claude-code",
			SessionURI:  "lap://claude-code/_live_watermark",
			SourceKind:  "watermark",
			Locator:     "claude agents",
			CursorToken: strconv.FormatInt(nowMs, 10),
			MtimeMs:     nowMs,
		})
	}()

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
	liveURIs := make(map[string]struct{}, len(items))
	for _, item := range items {
		id := stringFromMap(item, "sessionId", "session_id", "id")
		if id == "" {
			continue
		}
		uri := "lap://claude-code/" + id
		liveURIs[uri] = struct{}{}

		rawStatus := stringFromMap(item, "status", "state")
		status := "stopped"
		ownership := "observed"
		if rawStatus != "" {
			status = mapExternalStatus(rawStatus)
			if status != "stopped" {
				ownership = "attached"
			}
		}
		lifecycleState := "terminal"
		switch status {
		case "running", "starting", "blocked":
			lifecycleState = "running"
		case "idle":
			lifecycleState = "idle"
		}
		pid := int(sqliteAnyToInt64(item["pid"]))
		agentPath := stringFromMap(item, "path")
		if agentPath == "" {
			if name := stringFromMap(item, "agentName", "agent_name", "name"); name != "" {
				agentPath = "/root/" + name
			}
		}
		caps := map[string]any{}
		if existing, getErr := st.GetSession(ctx, uri); getErr == nil && existing != nil {
			caps = parseCapsMap(existing.CapabilitiesJSON)
		}
		caps["lifecycleState"] = lifecycleState
		caps["statusSource"] = "claude_live_probe"
		if kind := stringFromMap(item, "kind"); kind != "" {
			caps["kind"] = kind
		}
		capsJSON := marshalCapsMap(caps)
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
			SessionURI:       uri,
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

	// Reconcile previously attached non-managed Claude sessions absent from the live probe snapshot.
	activeRows, _, _, listErr := st.ListSessionsFiltered(ctx, store.SessionFilter{
		IncludeAll:       false,
		IncludeSubagents: true,
		Driver:           "claude-code",
	})
	if listErr == nil {
		reconcileNow := time.Now().UnixMilli()
		for i := range activeRows {
			row := &activeRows[i]
			if row.Ownership != "attached" || strings.TrimSpace(row.SocketPath) != "" {
				continue
			}
			if _, ok := liveURIs[row.SessionURI]; ok {
				continue
			}
			row.Ownership = "observed"
			row.Status = "stopped"
			row.CapabilitiesJSON = mergeLifecycleCaps(row.CapabilitiesJSON, "terminal", "claude_live_probe_absent")
			row.UpdatedAt = reconcileNow
			if st.UpsertSession(ctx, row) == nil {
				rep.SessionsUpserted++
			}
		}
	}
}

type fileWithMtime struct {
	path    string
	mtimeMs int64
}

func walkFilesWithMtime(root, suffix string, skipFile func(name string) bool) []fileWithMtime {
	return walkFilesWithMtimePruned(root, suffix, skipFile, 0)
}

func walkFilesWithMtimePruned(root, suffix string, skipFile func(name string) bool, dirWatermarkMs int64) []fileWithMtime {
	info, err := os.Stat(root)
	if err != nil || !info.IsDir() {
		return nil
	}
	lowerSuffix := strings.ToLower(suffix)
	cutoffDir := dirWatermarkMs - 2000
	var out []fileWithMtime
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if d.IsDir() {
			if p != root && dirWatermarkMs > 0 {
				if fi, err := d.Info(); err == nil && fi.ModTime().UnixMilli() < cutoffDir {
					return filepath.SkipDir
				}
			}
			return nil
		}
		name := d.Name()
		if !strings.HasSuffix(strings.ToLower(name), lowerSuffix) {
			return nil
		}
		if skipFile != nil && skipFile(name) {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return nil
		}
		out = append(out, fileWithMtime{path: p, mtimeMs: fi.ModTime().UnixMilli()})
		return nil
	})
	return out
}

func readClaudeJSONLHeaderMeta(filePath string, mtimeMs int64) *store.Session {
	f, err := os.Open(filePath)
	if err != nil {
		return nil
	}
	defer f.Close()

	var sessionID, cwd, gitBranch, agentPath string
	isSubagent := strings.Contains(filePath, string(filepath.Separator)+"subagents"+string(filepath.Separator))

	r := bufio.NewReaderSize(f, 8*1024)
	for i := 0; i < 6; i++ {
		line, readErr := r.ReadBytes('\n')
		if len(line) > 0 {
			var hdr struct {
				SessionID        string `json:"sessionId"`
				SessionIDSnake   string `json:"session_id"`
				Cwd              string `json:"cwd"`
				ProjectPath      string `json:"projectPath"`
				WorkingDirectory string `json:"workingDirectory"`
				GitBranch        string `json:"gitBranch"`
				GitBranchSnake   string `json:"git_branch"`
				IsSidechain      bool   `json:"isSidechain"`
				AgentName        string `json:"agentName"`
				AgentNameSnake   string `json:"agent_name"`
			}
			if json.Unmarshal(line, &hdr) == nil {
				if sessionID == "" {
					sessionID = firstNonEmpty(hdr.SessionID, hdr.SessionIDSnake)
				}
				if cwd == "" {
					cwd = firstNonEmpty(hdr.Cwd, hdr.ProjectPath, hdr.WorkingDirectory)
				}
				if gitBranch == "" {
					gitBranch = firstNonEmpty(hdr.GitBranch, hdr.GitBranchSnake)
				}
				if hdr.IsSidechain {
					isSubagent = true
					if name := firstNonEmpty(hdr.AgentName, hdr.AgentNameSnake); name != "" && agentPath == "" {
						agentPath = "/root/" + name
					}
				}
				if sessionID != "" && cwd != "" {
					break
				}
			}
		}
		if readErr != nil {
			break
		}
	}

	if sessionID == "" || isSubagent {
		// For subagents, derive a distinct URI from filename so subagents never overwrite parent session URI.
		if isSubagent {
			sessionID = deriveSessionIDFromFilename(filePath)
		} else {
			sessionID = deriveSessionIDFromFilename(filePath)
		}
	}

	caps := map[string]any{
		"transcriptPath": filePath,
		"lifecycleState": "terminal",
		"statusSource":   "claude_jsonl_historical",
	}
	if isSubagent {
		caps["isSubagent"] = true
	}
	capsJSON := "{}"
	if b, err := json.Marshal(caps); err == nil {
		capsJSON = string(b)
	}

	return &store.Session{
		SessionURI:       "lap://claude-code/" + sessionID,
		Driver:           "claude-code",
		Path:             agentPath,
		Ownership:        "observed",
		Cwd:              cwd,
		GitBranch:        gitBranch,
		Status:           "stopped",
		CapabilitiesJSON: capsJSON,
		UpdatedAt:        mtimeMs,
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func syncClaudeProjectJSONL(ctx context.Context, st *store.Store, claudeHome string, opts SyncOptions, maxBodyFiles int, rep *SyncReport) {
	scanStartMs := time.Now().UnixMilli()
	// 1. Uncapped metadata discovery pass (watermark-accelerated + dir-mtime pruned + parallel workers).
	watermark := int64(0)
	if !opts.FullScan {
		if src, err := st.GetTranscriptSource(ctx, "claude-projects:watermark"); err == nil && src != nil {
			watermark = src.MtimeMs
		}
	}
	allFiles := walkFilesWithMtimePruned(filepath.Join(claudeHome, "projects"), ".jsonl", nil, watermark)
	if len(allFiles) == 0 {
		if scanStartMs > watermark {
			_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
				SourceID:    "claude-projects:watermark",
				Driver:      "claude-code",
				SessionURI:  "lap://claude-code/_watermark",
				SourceKind:  "watermark",
				Locator:     filepath.Join(claudeHome, "projects"),
				CursorToken: strconv.FormatInt(scanStartMs, 10),
				MtimeMs:     scanStartMs,
			})
		}
		return
	}
	var changed []fileWithMtime
	maxMtime := watermark
	for _, f := range allFiles {
		if f.mtimeMs > maxMtime {
			maxMtime = f.mtimeMs
		}
		if f.mtimeMs > watermark {
			changed = append(changed, f)
		}
	}

	if len(changed) > 0 {
		workers := goruntime.NumCPU()
		if workers > 16 {
			workers = 16
		}
		if workers < 2 {
			workers = 2
		}
		jobs := make(chan fileWithMtime, len(changed))
		for _, f := range changed {
			jobs <- f
		}
		close(jobs)

		var mu sync.Mutex
		batch := make([]*store.Session, 0, len(changed))
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var local []*store.Session
				for f := range jobs {
					if ctx.Err() != nil {
						return
					}
					if sess := readClaudeJSONLHeaderMeta(f.path, f.mtimeMs); sess != nil {
						local = append(local, sess)
					}
				}
				if len(local) > 0 {
					mu.Lock()
					batch = append(batch, local...)
					mu.Unlock()
				}
			}()
		}
		wg.Wait()

		if len(batch) > 0 {
			if err := st.UpsertSessionsBatchPassive(ctx, batch); err != nil {
				rep.Warnings = append(rep.Warnings, fmt.Sprintf("claude projects batch upsert: %v", err))
			} else {
				rep.SessionsUpserted += len(batch)
			}
		}
	}
	if scanStartMs > maxMtime {
		maxMtime = scanStartMs
	}
	if maxMtime > watermark {
		_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID:    "claude-projects:watermark",
			Driver:      "claude-code",
			SessionURI:  "lap://claude-code/_watermark",
			SourceKind:  "watermark",
			Locator:     filepath.Join(claudeHome, "projects"),
			CursorToken: strconv.FormatInt(maxMtime, 10),
			MtimeMs:     maxMtime,
		})
	}

	// 2. Eager full-text FTS5 body indexing on newest root/recent files (bounded unless --full).
	var bodyFiles []fileWithMtime
	if !opts.FullScan && watermark > 0 {
		cutoff := watermark - 2000
		for _, f := range allFiles {
			if f.mtimeMs >= cutoff {
				bodyFiles = append(bodyFiles, f)
			}
		}
	} else {
		bodyFiles = allFiles
	}
	sort.Slice(bodyFiles, func(i, j int) bool {
		if bodyFiles[i].mtimeMs != bodyFiles[j].mtimeMs {
			return bodyFiles[i].mtimeMs > bodyFiles[j].mtimeMs
		}
		return bodyFiles[i].path < bodyFiles[j].path
	})
	if maxBodyFiles > 0 && len(bodyFiles) > maxBodyFiles {
		bodyFiles = bodyFiles[:maxBodyFiles]
	}
	for _, f := range bodyFiles {
		if ctx.Err() != nil {
			return
		}
		syncClaudeJSONLFile(ctx, st, f.path, "claude-code", "lap://claude-code/", rep)
	}
}

func syncClaudeCoworkJSONL(ctx context.Context, st *store.Store, appSupport string, opts SyncOptions, maxFiles int, rep *SyncReport) {
	scanStartMs := time.Now().UnixMilli()
	const wmID = "claude-cowork-jsonl:watermark"
	var watermark int64
	if !opts.FullScan {
		if src, err := st.GetTranscriptSource(ctx, wmID); err == nil && src != nil {
			watermark = src.MtimeMs
		}
	}
	allFiles := walkFilesWithMtimePruned(filepath.Join(appSupport, "local-agent-mode-sessions"), ".jsonl", nil, watermark)
	if len(allFiles) == 0 {
		if scanStartMs > watermark {
			_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
				SourceID:    wmID,
				Driver:      "claude-cowork",
				SessionURI:  "lap://claude-cowork/_jsonl_watermark",
				SourceKind:  "watermark",
				Locator:     filepath.Join(appSupport, "local-agent-mode-sessions"),
				CursorToken: strconv.FormatInt(scanStartMs, 10),
				MtimeMs:     scanStartMs,
			})
		}
		return
	}
	sort.Slice(allFiles, func(i, j int) bool {
		if allFiles[i].mtimeMs != allFiles[j].mtimeMs {
			return allFiles[i].mtimeMs > allFiles[j].mtimeMs
		}
		return allFiles[i].path < allFiles[j].path
	})
	maxMtime := allFiles[0].mtimeMs
	if maxFiles > 0 && len(allFiles) > maxFiles {
		allFiles = allFiles[:maxFiles]
	}
	for _, f := range allFiles {
		if ctx.Err() != nil {
			return
		}
		if !opts.FullScan && watermark > 0 && f.mtimeMs < watermark-2000 {
			continue
		}
		syncClaudeJSONLFile(ctx, st, f.path, "claude-cowork", "lap://claude-cowork/", rep)
	}
	if scanStartMs > maxMtime {
		maxMtime = scanStartMs
	}
	if maxMtime > watermark {
		_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID:    wmID,
			Driver:      "claude-cowork",
			SessionURI:  "lap://claude-cowork/_jsonl_watermark",
			SourceKind:  "watermark",
			Locator:     filepath.Join(appSupport, "local-agent-mode-sessions"),
			CursorToken: strconv.FormatInt(maxMtime, 10),
			MtimeMs:     maxMtime,
		})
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

func isClaudeNonSessionJSON(name string) bool {
	switch strings.ToLower(name) {
	case "scheduled-tasks.json", "tasks.json", "manifest.json", "plugin.json",
		"cowork-gb-cache.json", "remote-session-spaces.json", ".claude.json":
		return true
	}
	return false
}

type claudeDesktopMeta struct {
	SessionID        string          `json:"sessionId"`
	SessionIDSnake   string          `json:"session_id"`
	CLISessionID     string          `json:"cliSessionId"`
	ID               string          `json:"id"`
	Cwd              string          `json:"cwd"`
	ProjectPath      string          `json:"projectPath"`
	WorkingDirectory string          `json:"workingDirectory"`
	OriginCwd        string          `json:"originCwd"`
	GitBranch        string          `json:"gitBranch"`
	GitBranchSnake   string          `json:"git_branch"`
	Branch           string          `json:"branch"`
	LastActivityAt   any             `json:"lastActivityAt"`
	UpdatedAt        any             `json:"updatedAt"`
	UpdatedAtSnake   any             `json:"updated_at"`
	Title            string          `json:"title"`
	Name             string          `json:"name"`
	Model            string          `json:"model"`
	IsArchived       bool            `json:"isArchived"`
	PostTurnSummary  string          `json:"postTurnSummary"`
	SpawnedFrom      json.RawMessage `json:"spawnedFrom"`
}

func syncClaudeDesktopMetadata(ctx context.Context, st *store.Store, appSupport, driver, uriPrefix, subDir, watermarkID string, opts SyncOptions, rep *SyncReport) {
	scanStartMs := time.Now().UnixMilli()
	watermark := int64(0)
	if !opts.FullScan {
		if src, err := st.GetTranscriptSource(ctx, watermarkID); err == nil && src != nil {
			watermark = src.MtimeMs
		}
	}
	// Strictly scan only .json session files (never touch any .key or non-session config files).
	allFiles := walkFilesWithMtimePruned(filepath.Join(appSupport, subDir), ".json", isClaudeNonSessionJSON, watermark)
	if len(allFiles) == 0 {
		if scanStartMs > watermark {
			_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
				SourceID:    watermarkID,
				Driver:      driver,
				SessionURI:  uriPrefix + "_watermark",
				SourceKind:  "watermark",
				Locator:     filepath.Join(appSupport, subDir),
				CursorToken: strconv.FormatInt(scanStartMs, 10),
				MtimeMs:     scanStartMs,
			})
		}
		return
	}

	var changed []fileWithMtime
	maxMtime := watermark
	for _, f := range allFiles {
		if f.mtimeMs > maxMtime {
			maxMtime = f.mtimeMs
		}
		if f.mtimeMs > watermark {
			changed = append(changed, f)
		}
	}
	if len(changed) == 0 {
		if scanStartMs > watermark {
			_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
				SourceID:    watermarkID,
				Driver:      driver,
				SessionURI:  uriPrefix + "_watermark",
				SourceKind:  "watermark",
				Locator:     filepath.Join(appSupport, subDir),
				CursorToken: strconv.FormatInt(scanStartMs, 10),
				MtimeMs:     scanStartMs,
			})
		}
		return
	}
	rep.SourcesScanned += len(changed)

	workers := goruntime.NumCPU()
	if workers > 16 {
		workers = 16
	}
	if workers < 2 {
		workers = 2
	}
	jobs := make(chan fileWithMtime, len(changed))
	for _, f := range changed {
		jobs <- f
	}
	close(jobs)

	var mu sync.Mutex
	batch := make([]*store.Session, 0, len(changed))
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]*store.Session, 0, 64)
			for f := range jobs {
				if ctx.Err() != nil {
					return
				}
				data, err := os.ReadFile(f.path)
				if err != nil || len(data) == 0 {
					continue
				}
				var meta claudeDesktopMeta
				if err := json.Unmarshal(data, &meta); err != nil {
					continue
				}
				sessionID := firstNonEmpty(meta.CLISessionID, meta.SessionID, meta.SessionIDSnake, meta.ID)
				if sessionID == "" {
					sessionID = deriveSessionIDFromFilename(f.path)
				}
				updatedAt := parseTimestampMs(
					meta.LastActivityAt,
					parseTimestampMs(meta.UpdatedAt, parseTimestampMs(meta.UpdatedAtSnake, f.mtimeMs)),
				)
				caps := map[string]any{
					"desktopSource": subDir,
				}
				if t := firstNonEmpty(meta.Title, meta.Name); t != "" {
					caps["title"] = t
				}
				if m := strings.TrimSpace(meta.Model); m != "" {
					caps["model"] = m
				}
				if meta.IsArchived {
					caps["archived"] = true
				}
				if s := strings.TrimSpace(meta.PostTurnSummary); s != "" {
					caps["preview"] = truncateSnippet(s, 512)
				}
				if len(meta.SpawnedFrom) > 0 && string(meta.SpawnedFrom) != "null" && string(meta.SpawnedFrom) != "\"\"" {
					caps["isSubagent"] = true
				}
				capsJSON := "{}"
				if b, err := json.Marshal(caps); err == nil {
					capsJSON = string(b)
				}
				local = append(local, &store.Session{
					SessionURI:       uriPrefix + sessionID,
					Driver:           driver,
					Ownership:        "observed",
					Cwd:              firstNonEmpty(meta.Cwd, meta.ProjectPath, meta.WorkingDirectory, meta.OriginCwd),
					GitBranch:        firstNonEmpty(meta.GitBranch, meta.GitBranchSnake, meta.Branch),
					Status:           "stopped",
					CapabilitiesJSON: capsJSON,
					UpdatedAt:        updatedAt,
				})
			}
			if len(local) > 0 {
				mu.Lock()
				batch = append(batch, local...)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if len(batch) > 0 {
		if err := st.UpsertSessionsBatchPassive(ctx, batch); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s desktop batch upsert: %v", driver, err))
		} else {
			rep.SessionsUpserted += len(batch)
		}
	}
	_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID:    watermarkID,
		Driver:      driver,
		SessionURI:  uriPrefix + "_watermark",
		SourceKind:  "watermark",
		Locator:     filepath.Join(appSupport, subDir),
		CursorToken: strconv.FormatInt(maxMtime, 10),
		MtimeMs:     maxMtime,
	})
}

// ResolveClaudeTranscriptPath locates a Claude Code or Claude Cowork JSONL transcript on disk
// from a session URI or raw session ID.
func ResolveClaudeTranscriptPath(driver, uriOrID string) string {
	sid := strings.TrimSpace(uriOrID)
	sid = strings.TrimPrefix(sid, "lap://claude-code/")
	sid = strings.TrimPrefix(sid, "lap://claude-cowork/")
	sid = strings.TrimPrefix(sid, "lap://claude/")
	if sid == "" {
		return ""
	}
	drv := strings.ToLower(strings.TrimSpace(driver))
	if drv == "claude-cowork" {
		if appSupport := ClaudeAppSupport(); appSupport != "" {
			root := filepath.Join(appSupport, "local-agent-mode-sessions")
			var found string
			_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
				if err != nil || d.IsDir() {
					return nil
				}
				if strings.EqualFold(d.Name(), sid+".jsonl") {
					found = p
					return fs.SkipAll
				}
				return nil
			})
			if found != "" {
				return found
			}
		}
	}
	if home := ClaudeHome(); home != "" {
		if matches, _ := filepath.Glob(filepath.Join(home, "projects", "*", sid+".jsonl")); len(matches) > 0 {
			for _, p := range matches {
				if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
					return p
				}
			}
		}
	}
	return ""
}
