package indexer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	lapruntime "github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func syncCodex(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	home := CodexHome()
	if home == "" {
		return
	}

	syncCodexSQLite(ctx, st, home, opts, rep)
	syncCodexJSONL(ctx, st, home, opts, rep)

	if opts.IncludeCloud && !LiveCLIProbesDisabled() {
		syncCodexCloud(ctx, st, rep)
	}
}

func findNewestCodexStateDB(codexHome string) string {
	matches, err := filepath.Glob(filepath.Join(codexHome, "state_*.sqlite"))
	if err != nil || len(matches) == 0 {
		return ""
	}
	type candidate struct {
		path  string
		ver   int
		mtime int64
	}
	cands := make([]candidate, 0, len(matches))
	for _, m := range matches {
		fi, err := os.Stat(m)
		if err != nil || fi.IsDir() {
			continue
		}
		base := filepath.Base(m)
		verStr := strings.TrimSuffix(strings.TrimPrefix(base, "state_"), ".sqlite")
		ver, _ := strconv.Atoi(verStr)
		cands = append(cands, candidate{
			path:  m,
			ver:   ver,
			mtime: fi.ModTime().UnixNano(),
		})
	}
	if len(cands) == 0 {
		return ""
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].mtime != cands[j].mtime {
			return cands[i].mtime > cands[j].mtime
		}
		if cands[i].ver != cands[j].ver {
			return cands[i].ver > cands[j].ver
		}
		return cands[i].path > cands[j].path
	})
	return cands[0].path
}

func loadCodexLoadedThreads(codexHome string) map[string]struct{} {
	out := map[string]struct{}{}
	p := filepath.Join(codexHome, "app-server-daemon", "loaded-threads.json")
	data, err := os.ReadFile(p)
	if err != nil || len(data) == 0 {
		return out
	}

	var strSlice []string
	if json.Unmarshal(data, &strSlice) == nil && len(strSlice) > 0 {
		for _, id := range strSlice {
			if strings.TrimSpace(id) != "" {
				out[strings.TrimSpace(id)] = struct{}{}
			}
		}
		return out
	}

	var objSlice []map[string]any
	if json.Unmarshal(data, &objSlice) == nil && len(objSlice) > 0 {
		for _, item := range objSlice {
			if id := stringFromMap(item, "id", "thread_id", "threadId"); id != "" {
				out[id] = struct{}{}
			}
		}
		return out
	}

	var obj map[string]any
	if json.Unmarshal(data, &obj) == nil {
		for _, key := range []string{"threads", "loaded", "threadIds", "thread_ids", "items"} {
			if arr, ok := obj[key].([]any); ok {
				for _, elem := range arr {
					switch v := elem.(type) {
					case string:
						if strings.TrimSpace(v) != "" {
							out[strings.TrimSpace(v)] = struct{}{}
						}
					case map[string]any:
						if id := stringFromMap(v, "id", "thread_id", "threadId"); id != "" {
							out[id] = struct{}{}
						}
					}
				}
				return out
			}
		}
		// Map keyed by thread id.
		for k := range obj {
			if strings.TrimSpace(k) != "" {
				out[strings.TrimSpace(k)] = struct{}{}
			}
		}
	}
	return out
}

func syncCodexSQLite(ctx context.Context, st *store.Store, codexHome string, opts SyncOptions, rep *SyncReport) {
	dbPath := findNewestCodexStateDB(codexHome)
	if dbPath == "" {
		reconcileCodexLiveSessions(ctx, st, codexHome, rep)
		return
	}

	const sigSourceID = "codex:sqlite:threads:sig"
	sig := sqliteDBSignature(dbPath)
	if !opts.FullScan {
		if prev, err := st.GetTranscriptSource(ctx, sigSourceID); err == nil && prev != nil && prev.CursorToken == sig && prev.Locator == dbPath {
			// DB unchanged: skip full SQLite scan/upsert, but always reconcile OS writer locks and loaded threads.
			reconcileCodexLiveSessions(ctx, st, codexHome, rep)
			return
		}
	}
	rep.SourcesScanned++

	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(3000)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex sqlite open %s: %v", dbPath, err))
		return
	}
	defer db.Close()

	colSet, err := sqliteTableColumns(ctx, db, "threads")
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex sqlite inspect threads: %v", err))
		return
	}
	if len(colSet) == 0 || !colSet["id"] {
		return
	}

	desiredCols := []string{
		"id",
		"rollout_path",
		"cwd",
		"title",
		"archived",
		"git_branch",
		"git_origin_url",
		"agent_path",
		"source",
		"originator",
		"thread_source",
		"updated_at_ms",
		"updated_at",
		"preview",
	}
	var selectCols []string
	for _, c := range desiredCols {
		if colSet[c] {
			selectCols = append(selectCols, c)
		}
	}

	query := "SELECT " + strings.Join(selectCols, ", ") + " FROM threads"
	if colSet["updated_at_ms"] && colSet["updated_at"] {
		query += " ORDER BY COALESCE(updated_at_ms, updated_at, 0) DESC"
	} else if colSet["updated_at_ms"] {
		query += " ORDER BY COALESCE(updated_at_ms, 0) DESC"
	} else if colSet["updated_at"] {
		query += " ORDER BY COALESCE(updated_at, 0) DESC"
	}
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex sqlite query threads: %v", err))
		return
	}
	defer rows.Close()

	writerLocks, _ := probeCodexWriterLocks(codexHome)
	loaded := loadCodexLoadedThreads(codexHome)
	owners := lapruntime.CodexControlThreads(ctx)
	for id := range owners {
		loaded[id] = struct{}{}
	}
	batch := make([]*store.Session, 0, 256)

	for rows.Next() {
		if ctx.Err() != nil {
			return
		}
		rawVals := make([]any, len(selectCols))
		ptrs := make([]any, len(selectCols))
		for i := range rawVals {
			ptrs[i] = &rawVals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex sqlite scan row: %v", err))
			continue
		}

		rowMap := make(map[string]any, len(selectCols))
		for i, col := range selectCols {
			rowMap[col] = rawVals[i]
		}

		id := sqliteAnyToString(rowMap["id"])
		if id == "" {
			continue
		}

		rolloutPath := sqliteAnyToString(rowMap["rollout_path"])
		status, ownership, lifecycleState, statusSource := resolveCodexLiveState(id, rolloutPath, writerLocks, loaded)

		updatedAt := sqliteAnyToInt64(rowMap["updated_at_ms"])
		if updatedAt == 0 {
			updatedAt = sqliteAnyToInt64(rowMap["updated_at"])
		}
		if updatedAt > 0 {
			updatedAt = normalizeEpochMs(updatedAt)
		} else {
			updatedAt = time.Now().UnixMilli()
		}

		caps := map[string]any{
			"codexControlOwner": owners[id],
			"lifecycleState":    lifecycleState,
			"statusSource":      statusSource,
		}
		if v := sqliteAnyToString(rowMap["title"]); v != "" {
			caps["title"] = v
		}
		if rolloutPath != "" {
			caps["rolloutPath"] = rolloutPath
		}
		if v := sqliteAnyToString(rowMap["preview"]); v != "" {
			caps["preview"] = truncateSnippet(v, 512)
		}
		if v := sqliteAnyToString(rowMap["originator"]); v != "" {
			caps["originator"] = v
		}
		if v := sqliteAnyToString(rowMap["thread_source"]); v != "" {
			caps["threadSource"] = v
		}
		if src := sqliteAnyToString(rowMap["source"]); src != "" {
			if strings.HasPrefix(src, "{\"subagent\":") {
				caps["isSubagent"] = true
				var srcObj map[string]any
				if json.Unmarshal([]byte(src), &srcObj) == nil {
					if subObj, ok := srcObj["subagent"].(map[string]any); ok {
						if tsObj, ok := subObj["thread_spawn"].(map[string]any); ok {
							if pid := stringFromMap(tsObj, "parent_thread_id"); pid != "" {
								caps["parentSessionUri"] = "lap://codex/" + pid
							}
						}
					}
				}
			} else {
				caps["source"] = src
			}
		}
		if v, ok := rowMap["archived"]; ok && v != nil {
			if sqliteAnyToInt64(v) != 0 {
				caps["archived"] = true
			}
		}
		capsJSON := "{}"
		if len(caps) > 0 {
			if b, err := json.Marshal(caps); err == nil {
				capsJSON = string(b)
			}
		}

		batch = append(batch, &store.Session{
			SessionURI:       "lap://codex/" + id,
			Driver:           "codex",
			Path:             sqliteAnyToString(rowMap["agent_path"]),
			Ownership:        ownership,
			Cwd:              sqliteAnyToString(rowMap["cwd"]),
			GitRepo:          sqliteAnyToString(rowMap["git_origin_url"]),
			GitBranch:        sqliteAnyToString(rowMap["git_branch"]),
			Status:           status,
			CapabilitiesJSON: capsJSON,
			UpdatedAt:        updatedAt,
		})
	}

	if len(batch) > 0 {
		if err := st.UpsertSessionsBatch(ctx, batch); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex sqlite batch upsert: %v", err))
		} else {
			rep.SessionsUpserted += len(batch)
		}
	}
	_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID:    sigSourceID,
		Driver:      "codex",
		SessionURI:  "lap://codex/_sqlite_sig",
		SourceKind:  "sqlite_sig",
		Locator:     dbPath,
		CursorToken: sig,
		MtimeMs:     time.Now().UnixMilli(),
	})
}

func parseCapsMap(raw string) map[string]any {
	caps := map[string]any{}
	if raw != "" && raw != "{}" {
		_ = json.Unmarshal([]byte(raw), &caps)
	}
	return caps
}

func marshalCapsMap(caps map[string]any) string {
	if len(caps) == 0 {
		return "{}"
	}
	b, err := json.Marshal(caps)
	if err != nil {
		return "{}"
	}
	return string(b)
}

func mergeLifecycleCaps(raw, lifecycleState, statusSource string) string {
	caps := parseCapsMap(raw)
	if lifecycleState != "" {
		caps["lifecycleState"] = lifecycleState
	}
	if statusSource != "" {
		caps["statusSource"] = statusSource
	}
	return marshalCapsMap(caps)
}

// inspectCodexRolloutTail reads the last 16 KiB of rolloutPath and walks backwards
// over JSONL lines, skipping accounting/metadata entries, to determine whether the
// latest turn is actively running or idle.
func inspectCodexRolloutTail(rolloutPath string) (turnState string, ok bool) {
	if strings.TrimSpace(rolloutPath) == "" {
		return "unknown", false
	}
	f, err := os.Open(rolloutPath)
	if err != nil {
		return "unknown", false
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || fi.IsDir() || fi.Size() == 0 {
		return "unknown", false
	}

	const tailBytes int64 = 16384
	start := int64(0)
	if fi.Size() > tailBytes {
		start = fi.Size() - tailBytes
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return "unknown", false
	}
	buf, err := io.ReadAll(f)
	if err != nil || len(buf) == 0 {
		return "unknown", false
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
		evType := strings.ToLower(stringFromMap(obj, "type"))
		switch evType {
		case "", "token_usage_record", "session_meta", "turn_context":
			continue
		}

		payload, _ := obj["payload"].(map[string]any)
		payloadType := strings.ToLower(stringFromMap(payload, "type"))
		payloadRole := strings.ToLower(stringFromMap(payload, "role"))

		switch evType {
		case "event_msg":
			if payloadType == "token_count" || payloadType == "item_completed" {
				continue
			}
			switch payloadType {
			case "task_complete", "turn_complete", "task_aborted", "turn_aborted", "turn_cancelled", "thread_closed", "error":
				return "idle", true
			case "task_started", "turn_started", "user_message", "agent_reasoning",
				"exec_command_begin", "exec_command_end", "mcp_tool_call_begin", "mcp_tool_call_end",
				"patch_apply_begin", "patch_apply_end":
				return "running", true
			default:
				return "unknown", false
			}

		case "response_item":
			switch payloadType {
			case "function_call", "function_call_output", "custom_tool_call", "custom_tool_call_output", "reasoning":
				return "running", true
			}
			if payloadRole == "user" {
				return "running", true
			}
			return "unknown", false

		default:
			return "unknown", false
		}
	}
	return "unknown", false
}

func resolveCodexLiveState(threadID, rolloutPath string, writerLocks map[string]struct{}, loadedThreads map[string]struct{}) (status, ownership, lifecycleState, statusSource string) {
	_, hasLock := writerLocks[threadID]
	_, hasLoaded := loadedThreads[threadID]
	if hasLock || hasLoaded {
		ownership = "attached"
		base := "codex_loaded_threads"
		if hasLock {
			base = "codex_writer_lock"
		}
		turnState, ok := inspectCodexRolloutTail(rolloutPath)
		if ok && turnState == "running" {
			return "running", ownership, "running", base + "+rollout_tail"
		}
		if ok && turnState == "idle" {
			return "idle", ownership, "idle", base + "+rollout_tail"
		}
		return "idle", ownership, "unknown", base
	}
	return "stopped", "observed", "terminal", "codex_sqlite_historical"
}

func reconcileCodexLiveSessions(ctx context.Context, st *store.Store, codexHome string, rep *SyncReport) {
	writerLocks, _ := probeCodexWriterLocks(codexHome)
	loaded := loadCodexLoadedThreads(codexHome)
	owners := lapruntime.CodexControlThreads(ctx)
	for id := range owners {
		loaded[id] = struct{}{}
	}

	liveIDs := make(map[string]struct{}, len(writerLocks)+len(loaded))
	for id := range writerLocks {
		liveIDs[id] = struct{}{}
	}
	for id := range loaded {
		liveIDs[id] = struct{}{}
	}

	now := time.Now().UnixMilli()
	for id := range liveIDs {
		if ctx.Err() != nil {
			return
		}
		uri := "lap://codex/" + id
		existing, err := st.GetSession(ctx, uri)
		if err == nil && existing != nil {
			if existing.Ownership == "managed" || strings.TrimSpace(existing.SocketPath) != "" {
				continue
			}
			caps := parseCapsMap(existing.CapabilitiesJSON)
			rolloutPath := stringFromMap(caps, "rolloutPath")
			prevLifecycle := stringFromMap(caps, "lifecycleState")
			prevSource := stringFromMap(caps, "statusSource")

			status, ownership, lifecycleState, statusSource := resolveCodexLiveState(id, rolloutPath, writerLocks, loaded)
			if caps["codexControlOwner"] != owners[id] || existing.Status != status || existing.Ownership != ownership || prevLifecycle != lifecycleState || prevSource != statusSource {
				caps["codexControlOwner"] = owners[id]
				caps["lifecycleState"] = lifecycleState
				caps["statusSource"] = statusSource
				existing.Status = status
				existing.Ownership = ownership
				existing.CapabilitiesJSON = marshalCapsMap(caps)
				existing.UpdatedAt = now
				if st.UpsertSession(ctx, existing) == nil {
					rep.SessionsUpserted++
				}
			}
			continue
		}

		status, ownership, lifecycleState, statusSource := resolveCodexLiveState(id, "", writerLocks, loaded)
		sess := &store.Session{
			SessionURI:       uri,
			Driver:           "codex",
			Ownership:        ownership,
			Status:           status,
			CapabilitiesJSON: marshalCapsMap(map[string]any{"lifecycleState": lifecycleState, "statusSource": statusSource, "codexControlOwner": owners[id]}),
			UpdatedAt:        now,
		}
		if st.UpsertSession(ctx, sess) == nil {
			rep.SessionsUpserted++
		}
	}

	activeRows, _, _, err := st.ListSessionsFiltered(ctx, store.SessionFilter{
		IncludeAll:       false,
		IncludeSubagents: true,
		Driver:           "codex",
	})
	if err != nil {
		return
	}
	for i := range activeRows {
		if ctx.Err() != nil {
			return
		}
		row := &activeRows[i]
		if row.Ownership == "managed" || strings.TrimSpace(row.SocketPath) != "" {
			continue
		}
		id := strings.TrimPrefix(row.SessionURI, "lap://codex/")
		if _, isLive := liveIDs[id]; isLive {
			continue
		}
		row.Ownership = "observed"
		row.Status = "stopped"
		row.CapabilitiesJSON = mergeLifecycleCaps(row.CapabilitiesJSON, "terminal", "codex_lock_released")
		row.UpdatedAt = now
		if st.UpsertSession(ctx, row) == nil {
			rep.SessionsUpserted++
		}
	}
}

func sqliteTableColumns(ctx context.Context, db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	cols := map[string]bool{}
	for rows.Next() {
		var cid int
		var name, colType string
		var notNull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			return nil, err
		}
		cols[strings.ToLower(name)] = true
	}
	return cols, rows.Err()
}

func sqliteAnyToString(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(t)
	case []byte:
		return strings.TrimSpace(string(t))
	default:
		return strings.TrimSpace(fmt.Sprintf("%v", t))
	}
}

func sqliteAnyToInt64(v any) int64 {
	switch t := v.(type) {
	case nil:
		return 0
	case int64:
		return t
	case int:
		return int64(t)
	case float64:
		return int64(t)
	case bool:
		if t {
			return 1
		}
		return 0
	case string:
		if n, err := strconv.ParseInt(strings.TrimSpace(t), 10, 64); err == nil {
			return n
		}
		if parsed := parseTimestampMs(t, 0); parsed > 0 {
			return parsed
		}
	case []byte:
		if n, err := strconv.ParseInt(strings.TrimSpace(string(t)), 10, 64); err == nil {
			return n
		}
	}
	return 0
}

func syncCodexJSONL(ctx context.Context, st *store.Store, codexHome string, opts SyncOptions, rep *SyncReport) {
	maxFiles := effectiveMaxFiles(opts)
	const wmID = "codex:jsonl:dirwatermark"
	var watermarkMs int64
	if !opts.FullScan {
		if src, err := st.GetTranscriptSource(ctx, wmID); err == nil && src != nil {
			watermarkMs = src.MtimeMs
		}
	}

	var files []string
	var maxMtime int64 = watermarkMs
	if !opts.FullScan && watermarkMs > 0 {
		sessFiles, m1 := collectCodexFilesWatermarked(filepath.Join(codexHome, "sessions"), watermarkMs, maxFiles)
		files = append(files, sessFiles...)
		if m1 > maxMtime {
			maxMtime = m1
		}
		archDir := filepath.Join(codexHome, "archived_sessions")
		if fi, err := os.Stat(archDir); err == nil && fi.IsDir() && fi.ModTime().UnixMilli() >= watermarkMs-2000 {
			archFiles, m2 := collectCodexFilesWatermarked(archDir, watermarkMs, maxFiles)
			files = append(files, archFiles...)
			if m2 > maxMtime {
				maxMtime = m2
			}
		}
	} else {
		files = append(files, collectFiles(filepath.Join(codexHome, "sessions"), ".jsonl", maxFiles)...)
		files = append(files, collectFiles(filepath.Join(codexHome, "archived_sessions"), ".jsonl", maxFiles)...)
		for _, fp := range files {
			if fi, err := os.Stat(fp); err == nil && fi.ModTime().UnixMilli() > maxMtime {
				maxMtime = fi.ModTime().UnixMilli()
			}
		}
	}
	if maxFiles > 0 && len(files) > maxFiles {
		files = files[:maxFiles]
	}

	for _, filePath := range files {
		if ctx.Err() != nil {
			return
		}
		syncCodexJSONLFile(ctx, st, filePath, rep)
	}

	if maxMtime == 0 {
		maxMtime = time.Now().UnixMilli()
	}
	if maxMtime >= watermarkMs {
		_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID:    wmID,
			Driver:      "codex",
			SessionURI:  "lap://codex/_dirwatermark",
			SourceKind:  "watermark",
			Locator:     codexHome,
			CursorToken: strconv.FormatInt(maxMtime, 10),
			MtimeMs:     maxMtime,
		})
	}
}

// collectCodexFilesWatermarked walks a Codex JSONL directory while pruning old YYYY/MM/DD
// date subdirectories (older than watermark day - 1 day) and stale subdirs so warm sync
// avoids tens of thousands of stat syscalls.
func collectCodexFilesWatermarked(root string, watermarkMs int64, maxFiles int) ([]string, int64) {
	info, err := os.Stat(root)
	if err != nil || !info.IsDir() {
		return nil, watermarkMs
	}
	cutoffDay := time.UnixMilli(watermarkMs).UTC().Truncate(24 * time.Hour).Add(-24 * time.Hour)
	cutoffMtime := watermarkMs - 2000

	type fileEntry struct {
		path  string
		mtime int64
	}
	var entries []fileEntry
	maxMtime := watermarkMs

	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if d.IsDir() {
			if p == root {
				return nil
			}
			rel, err := filepath.Rel(root, p)
			if err != nil {
				return nil
			}
			fi, err := d.Info()
			if err != nil {
				return nil
			}
			dirMtime := fi.ModTime().UnixMilli()
			// If directory mtime is recent, always descend (covers newly created test/session dirs).
			if dirMtime >= cutoffMtime {
				return nil
			}
			// Check YYYY / YYYY/MM / YYYY/MM/DD date directory pruning.
			if older, isDate := isCodexDateDirOlderThan(rel, cutoffDay); isDate {
				if older {
					return filepath.SkipDir
				}
				return nil
			}
			// Non-date subdir older than watermark.
			return filepath.SkipDir
		}
		if !strings.HasSuffix(strings.ToLower(d.Name()), ".jsonl") {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return nil
		}
		mt := fi.ModTime().UnixMilli()
		if mt > maxMtime {
			maxMtime = mt
		}
		if mt >= cutoffMtime {
			entries = append(entries, fileEntry{path: p, mtime: mt})
		}
		return nil
	})

	sort.Slice(entries, func(i, j int) bool {
		if entries[i].mtime != entries[j].mtime {
			return entries[i].mtime > entries[j].mtime
		}
		return entries[i].path < entries[j].path
	})
	if maxFiles > 0 && len(entries) > maxFiles {
		entries = entries[:maxFiles]
	}
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.path
	}
	return out, maxMtime
}

func isCodexDateDirOlderThan(rel string, cutoffDay time.Time) (older bool, isDate bool) {
	parts := strings.Split(filepath.ToSlash(rel), "/")
	switch len(parts) {
	case 1:
		y, err := strconv.Atoi(parts[0])
		if err != nil || len(parts[0]) != 4 {
			return false, false
		}
		return y < cutoffDay.Year(), true
	case 2:
		y, err1 := strconv.Atoi(parts[0])
		m, err2 := strconv.Atoi(parts[1])
		if err1 != nil || err2 != nil || m < 1 || m > 12 {
			return false, false
		}
		endOfMonth := time.Date(y, time.Month(m)+1, 0, 23, 59, 59, 0, time.UTC)
		return endOfMonth.Before(cutoffDay), true
	case 3:
		y, err1 := strconv.Atoi(parts[0])
		m, err2 := strconv.Atoi(parts[1])
		d, err3 := strconv.Atoi(parts[2])
		if err1 != nil || err2 != nil || err3 != nil || m < 1 || m > 12 || d < 1 || d > 31 {
			return false, false
		}
		day := time.Date(y, time.Month(m), d, 0, 0, 0, 0, time.UTC)
		return day.Before(cutoffDay), true
	default:
		return false, false
	}
}

func syncCodexJSONLFile(ctx context.Context, st *store.Store, filePath string, rep *SyncReport) {
	rep.SourcesScanned++
	sourceID := "codex:jsonl:" + filePath

	existingSrc, err := st.GetTranscriptSource(ctx, sourceID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex get source %s: %v", filePath, err))
		return
	}
	startOffset := parseOffsetCursor(existingSrc)

	lines, newOffset, mtimeMs, err := readJSONLLinesIncremental(ctx, filePath, startOffset)
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex read jsonl %s: %v", filePath, err))
		return
	}
	if len(lines) == 0 && existingSrc != nil && newOffset == startOffset {
		return
	}

	sessionID := ""
	if existingSrc != nil && strings.HasPrefix(existingSrc.SessionURI, "lap://codex/") {
		sessionID = strings.TrimPrefix(existingSrc.SessionURI, "lap://codex/")
	}

	var cwd, gitBranch, gitRepo string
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
		evType := stringFromMap(obj, "type")
		ts := parseTimestampMs(obj["timestamp"], mtimeMs)
		payload, _ := obj["payload"].(map[string]any)

		switch evType {
		case "session_meta":
			meta := payload
			if meta == nil {
				meta = obj
			}
			if id := stringFromMap(meta, "id", "session_id", "sessionId"); id != "" {
				sessionID = id
			}
			if c := stringFromMap(meta, "cwd"); c != "" {
				cwd = c
			}
			if gitObj, ok := meta["git"].(map[string]any); ok {
				if b := stringFromMap(gitObj, "branch"); b != "" {
					gitBranch = b
				}
				if u := stringFromMap(gitObj, "repository_url", "origin_url"); u != "" {
					gitRepo = u
				}
			}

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

			case "function_call_output", "custom_tool_call_output":
				outText := stringFromMap(item, "output", "text")
				events = append(events, parsedEvent{
					turnID:    turnID,
					role:      "tool",
					kind:      "tool_result",
					text:      truncateSnippet(outText, maxSnippetBytes),
					rawOffset: ln.RawOffset,
					rawLen:    ln.RawLen,
					createdAt: ts,
				})

			case "reasoning":
				text := extractCodexText(item)
				if text != "" {
					events = append(events, parsedEvent{
						turnID:    turnID,
						role:      "assistant",
						kind:      "thinking",
						text:      truncateSnippet(text, maxSnippetBytes),
						rawOffset: ln.RawOffset,
						rawLen:    ln.RawLen,
						createdAt: ts,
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
					events = append(events, parsedEvent{
						turnID:       turnID,
						role:         role,
						kind:         kind,
						toolName:     toolName,
						filesTouched: files,
						text:         truncateSnippet(text, maxSnippetBytes),
						rawOffset:    ln.RawOffset,
						rawLen:       ln.RawLen,
						createdAt:    ts,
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
				events = append(events, parsedEvent{
					turnID:       turnID,
					role:         role,
					kind:         kind,
					toolName:     toolName,
					filesTouched: files,
					text:         truncateSnippet(text, maxSnippetBytes),
					rawOffset:    ln.RawOffset,
					rawLen:       ln.RawLen,
					createdAt:    ts,
				})
			}
		}
	}

	if sessionID == "" {
		sessionID = deriveSessionIDFromFilename(filePath)
	}
	sessionURI := "lap://codex/" + sessionID

	// Upsert session if missing (or enrich cwd/git metadata without clobbering attached status).
	existingSess, _ := st.GetSession(ctx, sessionURI)
	if existingSess == nil || cwd != "" || gitBranch != "" || gitRepo != "" {
		sess := &store.Session{
			SessionURI: sessionURI,
			Driver:     "codex",
			Ownership:  "observed",
			Cwd:        cwd,
			GitRepo:    gitRepo,
			GitBranch:  gitBranch,
			Status:     "stopped",
			UpdatedAt:  mtimeMs,
		}
		if upserted, err := upsertSessionPreserving(ctx, st, sess, false); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex upsert session %s: %v", sessionURI, err))
		} else if upserted && existingSess == nil {
			rep.SessionsUpserted++
		}
	}

	if len(events) > 0 {
		seq, err := st.NextTranscriptSeq(ctx, sessionURI)
		if err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex next seq %s: %v", sessionURI, err))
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
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex insert events %s: %v", sessionURI, err))
		} else {
			rep.EventsIndexed += len(batch)
		}
	}

	if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID:    sourceID,
		Driver:      "codex",
		SessionURI:  sessionURI,
		SourceKind:  "jsonl",
		Locator:     filePath,
		CursorToken: strconv.FormatInt(newOffset, 10),
		MtimeMs:     mtimeMs,
	}); err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex upsert source %s: %v", filePath, err))
	}
}

func extractCodexText(m map[string]any) string {
	if s := stringFromMap(m, "text", "output_text", "message", "output", "formatted_output"); s != "" {
		return s
	}
	if content, ok := m["content"]; ok {
		switch c := content.(type) {
		case string:
			return strings.TrimSpace(c)
		case []any:
			var parts []string
			for _, elem := range c {
				if blk, ok := elem.(map[string]any); ok {
					if t := stringFromMap(blk, "text", "output_text", "input_text"); t != "" {
						parts = append(parts, t)
					}
				}
			}
			if len(parts) > 0 {
				return strings.Join(parts, "\n")
			}
		}
	}
	if summary, ok := m["summary"].([]any); ok {
		var parts []string
		for _, elem := range summary {
			if blk, ok := elem.(map[string]any); ok {
				if t := stringFromMap(blk, "text"); t != "" {
					parts = append(parts, t)
				}
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	return ""
}

func normalizeRole(role, fallback string) string {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case "user":
		return "user"
	case "assistant", "model", "gemini":
		return "assistant"
	case "tool":
		return "tool"
	case "system", "developer":
		return "system"
	default:
		return fallback
	}
}

func deriveSessionIDFromFilename(filePath string) string {
	base := strings.TrimSuffix(filepath.Base(filePath), filepath.Ext(filePath))
	if base == "" {
		return "unknown"
	}
	return base
}

// ResolveCodexRolloutPath locates the JSONL rollout file on disk for a Codex thread ID or URI
// via read-only state_*.sqlite lookup or a scan of $CODEX_HOME/sessions.
func ResolveCodexRolloutPath(uriOrID string) string {
	threadID := strings.TrimSpace(uriOrID)
	threadID = strings.TrimPrefix(threadID, "lap://codex/")
	if threadID == "" {
		return ""
	}
	codexHome := CodexHome()
	if codexHome == "" {
		return ""
	}
	if dbPath := findNewestCodexStateDB(codexHome); dbPath != "" {
		dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(1500)", dbPath)
		if db, err := sql.Open("sqlite", dsn); err == nil {
			var rp sql.NullString
			if db.QueryRow("SELECT rollout_path FROM threads WHERE id = ? LIMIT 1", threadID).Scan(&rp) == nil && strings.TrimSpace(rp.String) != "" {
				if fi, sErr := os.Stat(strings.TrimSpace(rp.String)); sErr == nil && !fi.IsDir() {
					_ = db.Close()
					return strings.TrimSpace(rp.String)
				}
			}
			_ = db.Close()
		}
	}
	sessionsDir := filepath.Join(codexHome, "sessions")
	if fi, err := os.Stat(sessionsDir); err != nil || !fi.IsDir() {
		return ""
	}
	var bestPath string
	var bestMtime int64
	_ = filepath.WalkDir(sessionsDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		name := d.Name()
		if !strings.HasSuffix(strings.ToLower(name), ".jsonl") || !strings.Contains(name, threadID) {
			return nil
		}
		if fi, sErr := d.Info(); sErr == nil {
			if mt := fi.ModTime().UnixNano(); bestPath == "" || mt > bestMtime {
				bestPath = p
				bestMtime = mt
			}
		}
		return nil
	})
	return bestPath
}

func syncCodexCloud(ctx context.Context, st *store.Store, rep *SyncReport) {
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	codexBin := lapruntime.ResolveCodexBinary()
	if codexBin == "" {
		codexBin = "codex"
	}
	cmd := exec.CommandContext(probeCtx, codexBin, "cloud", "list", "--json")
	out, err := cmd.Output()
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex cloud list probe failed: %v", err))
		return
	}
	rep.SourcesScanned++

	items := extractJSONObjectList(out, "tasks", "items", "sessions", "data")
	for _, item := range items {
		id := stringFromMap(item, "id", "task_id", "taskId", "session_id")
		if id == "" {
			continue
		}
		status := mapExternalStatus(stringFromMap(item, "status", "state"))
		updatedAt := parseTimestampMs(item["updated_at"], parseTimestampMs(item["updatedAt"], time.Now().UnixMilli()))
		sess := &store.Session{
			SessionURI: "lap://codex-cloud/" + id,
			Driver:     "codex-cloud",
			Ownership:  "observed",
			Cwd:        stringFromMap(item, "cwd", "repo"),
			GitRepo:    stringFromMap(item, "git_repo", "repo_url", "repository"),
			GitBranch:  stringFromMap(item, "git_branch", "branch"),
			Status:     status,
			UpdatedAt:  updatedAt,
		}
		if upserted, err := upsertSessionPreserving(ctx, st, sess, true); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex-cloud upsert %s: %v", sess.SessionURI, err))
		} else if upserted {
			rep.SessionsUpserted++
		}
	}
}

func extractJSONObjectList(data []byte, containerKeys ...string) []map[string]any {
	var arr []map[string]any
	if json.Unmarshal(data, &arr) == nil {
		return arr
	}
	var obj map[string]any
	if json.Unmarshal(data, &obj) != nil {
		return nil
	}
	for _, k := range containerKeys {
		if list, ok := obj[k].([]any); ok {
			out := make([]map[string]any, 0, len(list))
			for _, elem := range list {
				if m, ok := elem.(map[string]any); ok {
					out = append(out, m)
				}
			}
			return out
		}
	}
	return nil
}

func mapExternalStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "running", "in_progress", "active", "working":
		return "running"
	case "idle", "ready", "waiting":
		return "idle"
	case "blocked", "needs_input", "permission":
		return "blocked"
	case "starting", "pending", "queued":
		return "starting"
	case "crashed", "failed", "error":
		return "crashed"
	default:
		return "stopped"
	}
}
