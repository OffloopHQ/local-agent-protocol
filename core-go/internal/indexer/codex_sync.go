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

	syncCache := NewHydrationCache()
	defer syncCache.Close()

	allBodiesOK := true
	for _, filePath := range files {
		if ctx.Err() != nil {
			return
		}
		if !syncCodexJSONLFileWithCache(ctx, st, filePath, syncCache, rep) {
			allBodiesOK = false
		}
	}

	if ctx.Err() != nil {
		return
	}
	if allBodiesOK {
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

	// Drain historical Codex sources needing v2 in-place tool upgrade independently
	// of codex:jsonl:dirwatermark and without starving new incremental sync.
	upgradeStaleCodexSourcesWithCache(ctx, st, opts, syncCache, rep)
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

type parsedCodexJSONL struct {
	SessionID        string
	SawPrimaryMeta   bool
	IdentityConflict bool
	InvalidJSONLines int
	Cwd              string
	GitBranch        string
	GitRepo          string
	Batch            []*store.TranscriptEvent
}

func parseCodexJSONLLines(
	ctx context.Context,
	filePath string,
	existingBound bool,
	initialSessionID string,
	lines []rawLine,
	mtimeMs int64,
	rep *SyncReport,
) (parsedCodexJSONL, bool) {
	return parseCodexJSONLLinesWithHeaderHint(ctx, filePath, existingBound, initialSessionID, "", lines, mtimeMs, rep)
}

// parseCodexJSONLLinesWithHeaderHint parses Codex JSONL records while enforcing
// session_meta identity consistency. When existingBound is false and headerWindowID
// is non-empty (meaning the 16-line header probe found no session_meta and resolved
// identity via filename), any later session_meta declaring a conflicting ID is
// rejected consistently with header peek, incremental sync, Disk Read, and Disk Search.
func parseCodexJSONLLinesWithHeaderHint(
	ctx context.Context,
	filePath string,
	existingBound bool,
	initialSessionID string,
	headerWindowID string,
	lines []rawLine,
	mtimeMs int64,
	rep *SyncReport,
) (parsedCodexJSONL, bool) {
	sessionID := initialSessionID
	var cwd, gitBranch, gitRepo string
	primaryMetaSeen := existingBound
	sawExplicitPrimaryMeta := false
	invalidJSONLines := 0
	allowedAncestors := make(map[string]struct{})
	headerAncestorsLoaded := false
	batch := make([]*store.TranscriptEvent, 0, len(lines))

	for _, ln := range lines {
		if ctx.Err() != nil {
			return parsedCodexJSONL{}, false
		}
		var obj map[string]any
		if err := json.Unmarshal(ln.Data, &obj); err != nil {
			invalidJSONLines++
			continue
		}
		evType := stringFromMap(obj, "type")
		ts := parseTimestampMs(obj["timestamp"], mtimeMs)
		payload, _ := obj["payload"].(map[string]any)

		if strings.EqualFold(evType, "session_meta") {
			meta := payload
			if meta == nil {
				meta = obj
			}
			id := stringFromMap(meta, "id", "session_id", "sessionId", "thread_id")
			ancestors := codexSessionMetaAncestorIDs(meta)

			isCopiedAncestor := false
			if !primaryMetaSeen {
				if headerWindowID != "" && id != "" && id != headerWindowID {
					if rep != nil {
						rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex late session_meta identity conflict for %s: expected lap://codex/%s got lap://codex/%s", filePath, headerWindowID, id))
					}
					return parsedCodexJSONL{IdentityConflict: true}, false
				}
				primaryMetaSeen = true
				if id != "" {
					sessionID = id
					sawExplicitPrimaryMeta = true
				}
				for _, anc := range ancestors {
					if anc != sessionID {
						allowedAncestors[anc] = struct{}{}
					}
				}
			} else if id != "" && id != sessionID {
				// Forked subagent rollouts copy the parent's session_meta after line 0.
				// In incremental sync, lazily verify line 0's declared ancestor chain so
				// a split flush is ignored while forged appended session_meta is rejected.
				if existingBound && !headerAncestorsLoaded {
					headerAncestorsLoaded = true
					hdr := peekCodexJSONLHeaderMetaCtx(ctx, filePath)
					if !hdr.Unreadable && hdr.ID == sessionID {
						for anc := range hdr.AncestorIDs {
							allowedAncestors[anc] = struct{}{}
						}
					}
				}
				if _, ok := allowedAncestors[id]; ok {
					isCopiedAncestor = true
					for _, anc := range ancestors {
						if anc != sessionID {
							allowedAncestors[anc] = struct{}{}
						}
					}
				} else {
					if rep != nil {
						rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex session_meta identity conflict for %s: expected lap://codex/%s got lap://codex/%s", filePath, sessionID, id))
					}
					return parsedCodexJSONL{IdentityConflict: true}, false
				}
			} else {
				for _, anc := range ancestors {
					if anc != sessionID {
						allowedAncestors[anc] = struct{}{}
					}
				}
			}

			if !isCopiedAncestor {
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
			} else {
				// Never let a copied ancestor header overwrite child cwd/git metadata;
				// only fill fields that were absent on the primary header.
				if cwd == "" {
					cwd = stringFromMap(meta, "cwd")
				}
				if gitObj, ok := meta["git"].(map[string]any); ok {
					if gitBranch == "" {
						gitBranch = stringFromMap(gitObj, "branch")
					}
					if gitRepo == "" {
						gitRepo = stringFromMap(gitObj, "repository_url", "origin_url")
					}
				}
			}
			continue
		}

		for _, ev := range parseCodexLineEvents(obj, maxSnippetBytes) {
			batch = append(batch, newTranscriptEventFromParsed("", filePath, ev, ln.RawOffset, ln.RawLen, ts))
		}
	}

	if sessionID == "" {
		sessionID = deriveCodexFilenameSessionID(filePath)
	}
	return parsedCodexJSONL{
		SessionID:        sessionID,
		SawPrimaryMeta:   sawExplicitPrimaryMeta,
		InvalidJSONLines: invalidJSONLines,
		Cwd:              cwd,
		GitBranch:        gitBranch,
		GitRepo:          gitRepo,
		Batch:            batch,
	}, true
}

// isPermanentSourceOpenErr classifies file-open / stat errors narrowly so transient
// OS failures (e.g. EMFILE, EIO) wrapped with ErrRawSourceUnavailable do NOT advance
// codex:jsonl:dirwatermark and remain retryable on subsequent warm syncs.
func isPermanentSourceOpenErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrRawSourceMissing) ||
		errors.Is(err, ErrRawSourceChanged) ||
		errors.Is(err, os.ErrNotExist) ||
		errors.Is(err, os.ErrPermission) ||
		os.IsNotExist(err) ||
		os.IsPermission(err)
}

func syncCodexJSONLFile(ctx context.Context, st *store.Store, filePath string, rep *SyncReport) bool {
	return syncCodexJSONLFileWithCache(ctx, st, filePath, nil, rep)
}

func syncCodexJSONLFileWithCache(ctx context.Context, st *store.Store, filePath string, syncCache *HydrationCache, rep *SyncReport) bool {
	rep.SourcesScanned++
	sourceID := "codex:jsonl:" + filePath

	existingSrc, err := st.GetTranscriptSource(ctx, sourceID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex get source %s: %v", filePath, err))
		return false
	}
	startOffset := parseOffsetCursor(existingSrc)

	// Upgrade any already-indexed legacy prefix in place before appending new lines.
	// If source identity verification fails or legacy subagent re-attribution cannot
	// complete atomically, block normal incremental append to prevent mixing sessions.
	if existingSrc != nil && startOffset > 0 {
		_, outcome := upgradeCodexSourceInPlaceWithCache(ctx, st, filePath, syncCache, rep)
		switch outcome {
		case codexUpgradeRepaired:
			return true
		case codexUpgradeBlockedPermanent:
			rep.CodexUpgradePending = true
			return true
		case codexUpgradeBlocked:
			rep.CodexUpgradePending = true
			return false
		case codexUpgradeIncomplete:
			rep.CodexUpgradePending = true
		}
	}

	if existingSrc != nil {
		fi, statErr := os.Stat(filePath)
		if statErr != nil {
			if !os.IsNotExist(statErr) {
				rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex stat jsonl %s: %v", filePath, statErr))
			}
			return isPermanentSourceOpenErr(statErr)
		}
		if startOffset >= 0 && fi.Size() == startOffset {
			return true
		}
	}

	// Open a single verified file descriptor for BOTH initial binding and incremental
	// append so both paths enforce the exact same header probe boundary (16 lines / 16 MiB)
	// and read bytes from the exact same descriptor without TOCTOU gaps. Pass nil to
	// openCodexVerifiedFile so each fd closes immediately when this function returns;
	// pass syncCache only to verifyAuthorizedCanonical for single-pass canonical path reuse.
	h, shouldClose, openErr := openCodexVerifiedFile(ctx, filePath, nil)
	if openErr != nil {
		if errors.Is(openErr, ErrRawSourceMissing) {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex open jsonl %s: %v", filePath, openErr))
		return isPermanentSourceOpenErr(openErr)
	}
	if shouldClose {
		defer h.close()
	}

	if h.headerUnreadable {
		if ctx.Err() != nil || h.headerTransient {
			// Cancellation, incomplete oversized tail at EOF, or non-permanent I/O error:
			// refuse bind/append and preserve retry semantics without advancing dirwatermark.
			return false
		}
		if existingSrc != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex unreadable header for %s: refusing incremental append", filePath))
		} else {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex unidentifiable oversized header %s: header probe budget exceeded before session_meta", filePath))
		}
		// Deterministic header budget exhaustion or rejected oversized header record:
		// refuse bind/append, preserve any existing cursor/events, and allow dirwatermark to advance.
		return true
	}

	if existingSrc != nil {
		prov, expectedID, hasExpectedID := ParseExactSessionURI(existingSrc.SessionURI)
		if !hasExpectedID || prov != "codex" || expectedID == "" {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex invalid existing session URI for %s: %q", filePath, existingSrc.SessionURI))
			// Deterministic malformed binding: refuse append, preserve cursor, and do not wedge dirwatermark.
			return true
		}
		var authorizedIDs []string
		if sess, sErr := st.GetSessionExact(ctx, existingSrc.SessionURI); sErr != nil {
			if !errors.Is(sErr, sql.ErrNoRows) {
				rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex get session %s: %v", existingSrc.SessionURI, sErr))
				return false
			}
		} else if sess != nil {
			authorizedIDs = ExtractAuthorizedNativeIDs(sess.CapabilitiesJSON)
		}
		// Match hydrateCodexJSONLEvent's O(1) single-fd identity check for normal
		// incremental appends: avoids O(N) directory walks when Codex SQLite misses
		// and avoids wedging dirwatermark on duplicate same-ID copies across sessions/
		// and archived_sessions/. Full canonical path verification remains enforced on
		// one-time legacy v1->v2 upgrades and forked-subagent re-attribution.
		actualID := h.headerID
		if actualID == "" {
			actualID = deriveCodexFilenameSessionID(filePath)
		}
		if actualID == "" || (actualID != expectedID && !idInSet(actualID, authorizedIDs)) {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex header identity conflict for %s: expected %s got %q", filePath, existingSrc.SessionURI, actualID))
			// Deterministic per-file identity conflict: refuse append, preserve cursor/events,
			// and return true so this file does not wedge codex:jsonl:dirwatermark.
			return true
		}
	}

	effectiveStart := startOffset
	if effectiveStart < 0 || effectiveStart > h.info.Size() {
		effectiveStart = 0
	}
	if existingSrc != nil && effectiveStart == h.info.Size() {
		return true
	}
	mtimeMs := h.info.ModTime().UnixMilli()
	sr := io.NewSectionReader(h.file, effectiveStart, h.info.Size()-effectiveStart)
	readRes, readErr := readJSONLLinesFromReaderWithOptions(ctx, sr, effectiveStart, true)
	startOffset = effectiveStart
	if rep != nil {
		rep.OversizedCompactedSkipped += readRes.OversizedSkipped
	}

	hasProgress := len(readRes.Lines) > 0 || readRes.NextOffset > startOffset
	if readErr != nil && !hasProgress {
		if !os.IsNotExist(readErr) {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex read jsonl %s: %v", filePath, readErr))
		}
		// Permanent per-file source limitations (e.g. >1 MiB non-compacted line, >16 MiB line,
		// permission, vanished file) must not permanently wedge the directory watermark.
		return isPermanentSourceReadErr(readErr)
	}
	if !hasProgress && existingSrc != nil {
		if readRes.HitDrainBudget {
			if rep != nil {
				rep.OversizedDrainPaused++
			}
			return false
		}
		return true
	}

	initialSessionID := ""
	existingBound := false
	if existingSrc != nil && strings.HasPrefix(existingSrc.SessionURI, "lap://codex/") {
		initialSessionID = strings.TrimPrefix(existingSrc.SessionURI, "lap://codex/")
		existingBound = initialSessionID != ""
	}
	headerWindowID := ""
	if !existingBound && h.headerID == "" {
		headerWindowID = deriveCodexFilenameSessionID(filePath)
	}

	parsed, ok := parseCodexJSONLLinesWithHeaderHint(ctx, filePath, existingBound, initialSessionID, headerWindowID, readRes.Lines, mtimeMs, rep)
	if !ok {
		// Deterministic session_meta identity conflict refuses binding/append
		// without wedging codex:jsonl:dirwatermark; cancellation stays retryable.
		if parsed.IdentityConflict {
			return true
		}
		return false
	}

	// For a brand-new source whose scan stopped early (budget pause, incomplete tail,
	// or rejected oversized record) before observing session_meta, do not bind a
	// filename-fallback session prematurely.
	if !existingBound && !parsed.SawPrimaryMeta && (readRes.HitDrainBudget || readRes.IncompleteTail || readErr != nil) {
		if readErr != nil {
			if !os.IsNotExist(readErr) {
				rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex read jsonl %s: %v", filePath, readErr))
			}
			return isPermanentSourceReadErr(readErr)
		}
		if readRes.HitDrainBudget {
			// Exceeded cumulative drain budget before exposing any session_meta:
			// treat as permanently unidentifiable header so it does not wedge
			// dirwatermark for all other sessions across subsequent syncs.
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex unidentifiable oversized header %s: drain budget reached before session_meta", filePath))
			return true
		}
		return true
	}

	if rep != nil && readRes.HitDrainBudget {
		rep.OversizedDrainPaused++
	}

	if hasProgress || existingSrc == nil {
		sessionURI := "lap://codex/" + parsed.SessionID
		for _, ev := range parsed.Batch {
			ev.SessionURI = sessionURI
		}

		// Upsert session if missing (or enrich cwd/git metadata without clobbering attached status).
		existingSess, _ := st.GetSession(ctx, sessionURI)
		if existingSess == nil || parsed.Cwd != "" || parsed.GitBranch != "" || parsed.GitRepo != "" {
			sess := &store.Session{
				SessionURI: sessionURI,
				Driver:     "codex",
				Ownership:  "observed",
				Cwd:        parsed.Cwd,
				GitRepo:    parsed.GitRepo,
				GitBranch:  parsed.GitBranch,
				Status:     "stopped",
				UpdatedAt:  mtimeMs,
			}
			if upserted, err := upsertSessionPreserving(ctx, st, sess, false); err != nil {
				rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex upsert session %s: %v", sessionURI, err))
				return false
			} else if upserted && existingSess == nil {
				rep.SessionsUpserted++
			}
		}

		inserted, err := st.CommitCodexTranscriptDelta(ctx, existingSrc, &store.TranscriptSource{
			SourceID:    sourceID,
			Driver:      "codex",
			SessionURI:  sessionURI,
			SourceKind:  "jsonl",
			Locator:     filePath,
			CursorToken: strconv.FormatInt(readRes.NextOffset, 10),
			MtimeMs:     mtimeMs,
		}, parsed.Batch)
		if err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex commit transcript delta %s: %v", sessionURI, err))
			return false
		}
		rep.EventsIndexed += inserted
	}

	if readErr != nil {
		if !os.IsNotExist(readErr) {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex read jsonl %s: %v", filePath, readErr))
		}
		return isPermanentSourceReadErr(readErr)
	}
	if readRes.HitDrainBudget {
		// Hold dirwatermark so the next sync resumes from committed readRes.NextOffset.
		return false
	}
	return true
}

const (
	codexUpgradeEventBatchSize = 200
	codexUpgradeMaxCASRetries  = 2
	codexWarmUpgradeMaxSources = 20
	codexWarmUpgradeMaxScanned = 100
	codexWarmUpgradeMaxMissing = 512
	codexCursorSaveTimeout     = 500 * time.Millisecond
)

// Package-private hooks used by tests to deterministically inject context cancellation
// mid-backfill or before atomic re-attribution commits without wall-clock flakes.
var (
	testCodexUpgradeAfterItem        func(scanned int)
	testCodexBeforeReattributeCommit func(filePath string)
)

func upgradeStaleCodexSources(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	upgradeStaleCodexSourcesWithCache(ctx, st, opts, nil, rep)
}

func upgradeStaleCodexSourcesWithCache(ctx context.Context, st *store.Store, opts SyncOptions, syncCache *HydrationCache, rep *SyncReport) {
	if ctx.Err() != nil {
		rep.CodexUpgradePending = true
		return
	}
	maxUpgraded := codexWarmUpgradeMaxSources
	maxScanned := codexWarmUpgradeMaxScanned
	maxMissing := codexWarmUpgradeMaxMissing
	if opts.FullScan {
		maxUpgraded = 0
		maxScanned = 0
		maxMissing = 0
	}

	var afterMtime int64
	var afterID string
	hasCursor := false
	startedWithCursor := false
	if !opts.FullScan {
		if cur, err := st.GetTranscriptSource(ctx, store.CodexUpgradeScanCursorSourceID); err == nil && cur != nil && cur.CursorToken == "1" {
			afterMtime = cur.MtimeMs
			afterID = cur.Locator
			hasCursor = true
			startedWithCursor = true
		}
	}

	saveCursor := func(active bool, mtime int64, sourceID string) {
		if opts.FullScan {
			return
		}
		tok := "0"
		if active {
			tok = "1"
		} else {
			mtime = 0
			sourceID = ""
		}
		// Use an independent bounded context so cursor persistence still succeeds
		// when the caller's sync budget context has just expired or been cancelled.
		saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), codexCursorSaveTimeout)
		defer cancel()
		if err := st.UpsertTranscriptSource(saveCtx, &store.TranscriptSource{
			SourceID:    store.CodexUpgradeScanCursorSourceID,
			Driver:      "codex",
			SessionURI:  "lap://codex/_upgrade_v2_cursor",
			SourceKind:  "watermark",
			Locator:     sourceID,
			CursorToken: tok,
			MtimeMs:     mtime,
		}); err != nil {
			rep.CodexUpgradePending = true
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex save upgrade scan cursor: %v", err))
		}
	}

	upgradedSources := 0
	scannedSources := 0
	missingSources := 0
	sawIncomplete := false
	lastVisitedMtime := afterMtime
	lastVisitedID := afterID
	visitedAny := false

	for {
		if ctx.Err() != nil {
			if visitedAny {
				saveCursor(true, lastVisitedMtime, lastVisitedID)
			}
			rep.CodexUpgradePending = true
			return
		}
		if maxUpgraded > 0 && upgradedSources >= maxUpgraded {
			if visitedAny {
				saveCursor(true, lastVisitedMtime, lastVisitedID)
			}
			if pending, err := HasPendingCodexUpgradeOnDisk(ctx, st); err != nil || pending {
				rep.CodexUpgradePending = true
			}
			return
		}
		if (maxScanned > 0 && scannedSources >= maxScanned) || (maxMissing > 0 && missingSources >= maxMissing) {
			if visitedAny {
				saveCursor(true, lastVisitedMtime, lastVisitedID)
			}
			rep.CodexUpgradePending = true
			return
		}

		page, nextMtime, nextID, hasMore, err := st.ListStaleCodexUpgradeSourcesPage(ctx, afterMtime, afterID, hasCursor, 32)
		if err != nil {
			if visitedAny {
				saveCursor(true, lastVisitedMtime, lastVisitedID)
			}
			rep.CodexUpgradePending = true
			return
		}
		if len(page) == 0 {
			if !hasMore {
				saveCursor(false, 0, "")
				if sawIncomplete {
					rep.CodexUpgradePending = true
				} else if startedWithCursor {
					if pending, pErr := HasPendingCodexUpgradeOnDisk(ctx, st); pErr != nil || pending {
						rep.CodexUpgradePending = true
					}
				}
				return
			}
			afterMtime, afterID, hasCursor = nextMtime, nextID, true
			lastVisitedMtime, lastVisitedID, visitedAny = nextMtime, nextID, true
			saveCursor(true, lastVisitedMtime, lastVisitedID)
			continue
		}

		for _, item := range page {
			if ctx.Err() != nil {
				if visitedAny {
					saveCursor(true, lastVisitedMtime, lastVisitedID)
				}
				rep.CodexUpgradePending = true
				return
			}
			if maxUpgraded > 0 && upgradedSources >= maxUpgraded {
				if visitedAny {
					saveCursor(true, lastVisitedMtime, lastVisitedID)
				}
				if pending, err := HasPendingCodexUpgradeOnDisk(ctx, st); err != nil || pending {
					rep.CodexUpgradePending = true
				}
				return
			}
			if (maxScanned > 0 && scannedSources >= maxScanned) || (maxMissing > 0 && missingSources >= maxMissing) {
				if visitedAny {
					saveCursor(true, lastVisitedMtime, lastVisitedID)
				}
				rep.CodexUpgradePending = true
				return
			}
			lastVisitedMtime = item.Source.MtimeMs
			lastVisitedID = item.Source.SourceID
			visitedAny = true
			if isCodexPathTrulyMissing(item.Source.Locator) {
				// Live-stat skip without persisting a suppression marker: if the vanished
				// file is later restored (even with its original old mtime), subsequent
				// Search and warm SyncAll immediately detect and upgrade it.
				missingSources++
				continue
			}
			scannedSources++
			progressed, outcome := upgradeCodexSourceInPlaceWithCache(ctx, st, item.Source.Locator, syncCache, rep)
			if progressed {
				upgradedSources++
			}
			if outcome != codexUpgradeDone && outcome != codexUpgradeRepaired {
				sawIncomplete = true
			}
			if testCodexUpgradeAfterItem != nil {
				testCodexUpgradeAfterItem(scannedSources)
			}
		}

		if !hasMore {
			saveCursor(false, 0, "")
			if sawIncomplete {
				rep.CodexUpgradePending = true
			} else if startedWithCursor {
				if pending, pErr := HasPendingCodexUpgradeOnDisk(ctx, st); pErr != nil || pending {
					rep.CodexUpgradePending = true
				}
			}
			return
		}
		afterMtime, afterID, hasCursor = nextMtime, nextID, true
		// Periodically persist completed page progress before budget can expire.
		saveCursor(true, lastVisitedMtime, lastVisitedID)
	}
}

func isCodexPathTrulyMissing(filePath string) bool {
	if strings.TrimSpace(filePath) == "" {
		return false
	}
	_, err := os.Lstat(filePath)
	return err != nil && os.IsNotExist(err)
}

// testCodexEvalSymlinks is a test-only seam to simulate canonical/managed path
// disappearance or transient symlink resolution errors between Stat and EvalSymlinks.
var testCodexEvalSymlinks func(string) (string, error)

func codexEvalSymlinks(path string) (string, error) {
	if testCodexEvalSymlinks != nil {
		return testCodexEvalSymlinks(path)
	}
	return filepath.EvalSymlinks(path)
}

func resolveCodexManagedTranscriptPath(filePath string) (resolved string, managed bool, unresolved bool) {
	codexHome := strings.TrimSpace(CodexHome())
	if codexHome == "" || strings.TrimSpace(filePath) == "" {
		return "", false, true
	}
	resolvedFile, err := codexEvalSymlinks(filepath.Clean(filePath))
	if err != nil {
		return "", false, true
	}
	rootUnresolved := false
	for _, sub := range []string{"sessions", "archived_sessions"} {
		root := filepath.Join(codexHome, sub)
		resolvedRoot, rErr := codexEvalSymlinks(root)
		if rErr != nil {
			if !os.IsNotExist(rErr) {
				rootUnresolved = true
			}
			continue
		}
		rel, relErr := filepath.Rel(resolvedRoot, resolvedFile)
		if relErr == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return resolvedFile, true, false
		}
	}
	if rootUnresolved {
		return "", false, true
	}
	return resolvedFile, false, false
}

func filenameMatchesCodexSessionID(filePath, sessionID string) bool {
	if sessionID == "" {
		return false
	}
	if deriveCodexFilenameSessionID(filePath) == sessionID {
		return true
	}
	stem := strings.TrimSuffix(filepath.Base(filePath), filepath.Ext(filePath))
	return stem == sessionID || strings.HasSuffix(stem, "-"+sessionID)
}

// isLegacyMisattributedForkedCodexFile checks whether an existing codex:jsonl:<path>
// source bound to existingSessionID is provably a legacy forked-subagent rollout whose
// copied ancestor session_meta overwrote line 0's child ID under older indexers.
// All proofs run on the same already-open file descriptor h to prevent TOCTOU spoofing.
func isLegacyMisattributedForkedCodexFile(ctx context.Context, h *codexVerifiedFile, filePath, existingSessionID string, cache *HydrationCache) bool {
	if h == nil || h.headerUnreadable || h.headerID == "" || existingSessionID == "" || h.headerID == existingSessionID {
		return false
	}
	if !filenameMatchesCodexSessionID(filePath, h.headerID) {
		return false
	}
	if _, isCopiedAncestor := h.headerCopiedMetas[existingSessionID]; !isCopiedAncestor {
		return false
	}
	childAuthOK, childAuthErr := h.verifyAuthorizedCanonical(ctx, h.headerID, nil, cache)
	return childAuthErr == nil && childAuthOK
}

// HasPendingCodexUpgradeOnDisk reports whether at least one stale Codex JSONL source
// still exists on disk (or cannot be proven absent, failing closed). Performs live
// os.Lstat checks without persisting suppression markers, so vanished files do not
// latch codex_index_upgrade_pending while any later restoration is detected immediately.
func HasPendingCodexUpgradeOnDisk(ctx context.Context, st *store.Store) (bool, error) {
	if st == nil {
		return false, nil
	}
	var afterMtime int64
	var afterID string
	hasCursor := false
	const maxPages = 64
	const pageSize = 64
	for page := 0; page < maxPages; page++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		items, nextMtime, nextID, hasMore, err := st.ListStaleCodexUpgradeSourcesPage(ctx, afterMtime, afterID, hasCursor, pageSize)
		if err != nil {
			return false, err
		}
		for _, item := range items {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			if !isCodexPathTrulyMissing(item.Source.Locator) {
				return true, nil
			}
		}
		if !hasMore {
			return false, nil
		}
		afterMtime, afterID, hasCursor = nextMtime, nextID, true
	}
	return true, nil
}

type codexUpgradeOutcome int

const (
	codexUpgradeDone codexUpgradeOutcome = iota
	codexUpgradeIncomplete
	codexUpgradeRepaired
	codexUpgradeBlocked
	codexUpgradeBlockedPermanent
)

// reattributeLegacyForkedCodexSource reads and parses the already-open verified
// forked-subagent file descriptor from offset 0 BEFORE mutating SQLite, then
// atomically purges the polluted parent binding and commits the child session
// events, source cursor, and v2 upgrade watermark in a single transaction.
//
// A rollout that cannot be parsed cleanly as it stands on disk returns
// codexUpgradeBlockedPermanent so it never holds back codex:jsonl:dirwatermark: any
// later write bumps its mtime, and upgradeStaleCodexSources retries it regardless.
// Only cancellation, I/O, and SQLite failures return codexUpgradeBlocked.
func reattributeLegacyForkedCodexSource(ctx context.Context, st *store.Store, h *codexVerifiedFile, filePath string, srcState *store.CodexStaleSource, rep *SyncReport) codexUpgradeOutcome {
	if ctx.Err() != nil || h == nil || h.file == nil || h.info == nil || srcState == nil {
		return codexUpgradeBlocked
	}
	mtimeMs := h.info.ModTime().UnixMilli()
	snapshotSize := h.info.Size()
	sr := io.NewSectionReader(h.file, 0, snapshotSize)
	readRes, err := readJSONLLinesFromReaderWithOptions(ctx, sr, 0, true)
	if err != nil && (ctx.Err() != nil || !isPermanentSourceReadErr(err)) {
		return codexUpgradeBlocked
	}
	refuse := func(reason string) codexUpgradeOutcome {
		if rep != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex reattribute refused for %s: %s", filePath, reason))
		}
		return codexUpgradeBlockedPermanent
	}
	if err != nil || readRes.HitDrainBudget {
		return refuse("unreadable oversized record")
	}
	if readRes.IncompleteTail || readRes.NextOffset != snapshotSize {
		return refuse("unfinished trailing record")
	}
	parsed, ok := parseCodexJSONLLines(ctx, filePath, false, "", readRes.Lines, mtimeMs, rep)
	if !ok && !parsed.IdentityConflict {
		return codexUpgradeBlocked
	}
	if !ok || parsed.SessionID != h.headerID {
		return refuse("session_meta identity conflict")
	}
	if parsed.InvalidJSONLines > 0 {
		return refuse(fmt.Sprintf("%d malformed JSON line(s)", parsed.InvalidJSONLines))
	}
	childURI := "lap://codex/" + parsed.SessionID
	if childURI == srcState.Source.SessionURI {
		return codexUpgradeBlockedPermanent
	}
	for _, ev := range parsed.Batch {
		ev.SessionURI = childURI
	}

	existingSess, _ := st.GetSession(ctx, childURI)
	if existingSess == nil || parsed.Cwd != "" || parsed.GitBranch != "" || parsed.GitRepo != "" {
		sess := &store.Session{
			SessionURI: childURI,
			Driver:     "codex",
			Ownership:  "observed",
			Cwd:        parsed.Cwd,
			GitRepo:    parsed.GitRepo,
			GitBranch:  parsed.GitBranch,
			Status:     "stopped",
			UpdatedAt:  mtimeMs,
		}
		if upserted, uErr := upsertSessionPreserving(ctx, st, sess, false); uErr != nil {
			if rep != nil {
				rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex upsert child session %s: %v", childURI, uErr))
			}
			return codexUpgradeBlocked
		} else if upserted && existingSess == nil && rep != nil {
			rep.SessionsUpserted++
		}
	}

	if testCodexBeforeReattributeCommit != nil {
		testCodexBeforeReattributeCommit(filePath)
	}
	if ctx.Err() != nil {
		return codexUpgradeBlocked
	}

	inserted, err := st.ReattributeCodexSourceAtomic(ctx, srcState.Source.SessionURI, srcState.Source.CursorToken, &store.TranscriptSource{
		SourceID:    srcState.Source.SourceID,
		Driver:      "codex",
		SessionURI:  childURI,
		SourceKind:  "jsonl",
		Locator:     filePath,
		CursorToken: strconv.FormatInt(readRes.NextOffset, 10),
		MtimeMs:     mtimeMs,
	}, parsed.Batch)
	if err != nil {
		if rep != nil && !errors.Is(err, store.ErrCodexUpgradeConflict) {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex reattribute source %s: %v", childURI, err))
		}
		return codexUpgradeBlocked
	}
	if rep != nil {
		rep.EventsIndexed += inserted
		rep.OversizedCompactedSkipped += readRes.OversizedSkipped
	}
	return codexUpgradeRepaired
}

// upgradeCodexSourceInPlace repairs legacy v1 Codex tool_call and tool_result
// rows for a single JSONL file in bounded CAS transactions without altering id, seq,
// offsets, or SQLite schema. Reuses the same single-fd canonical source authorization
// and line boundary framing as live hydration.
func upgradeCodexSourceInPlace(ctx context.Context, st *store.Store, filePath string, rep *SyncReport) (progressed bool, outcome codexUpgradeOutcome) {
	return upgradeCodexSourceInPlaceWithCache(ctx, st, filePath, nil, rep)
}

func upgradeCodexSourceInPlaceWithCache(ctx context.Context, st *store.Store, filePath string, cache *HydrationCache, rep *SyncReport) (progressed bool, outcome codexUpgradeOutcome) {
	if ctx.Err() != nil || strings.TrimSpace(filePath) == "" {
		return false, codexUpgradeIncomplete
	}
	srcState, err := st.GetCodexUpgradeSourceState(ctx, filePath)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, codexUpgradeDone
		}
		return false, codexUpgradeIncomplete
	}
	if srcState.SourceCursor <= 0 || (srcState.HasValidMarker && srcState.ValidUpgradeOffset == srcState.SourceCursor) {
		return false, codexUpgradeDone
	}

	if cache == nil {
		localCache := NewHydrationCache()
		defer localCache.Close()
		cache = localCache
	}

	// Open fd without caching the open handle in cache.codexFiles so batch
	// upgrades across many files never accumulate open file descriptors.
	h, shouldClose, openErr := openCodexVerifiedFile(ctx, filePath, nil)
	if openErr != nil {
		if errors.Is(openErr, ErrRawSourceMissing) && isCodexPathTrulyMissing(filePath) {
			return false, codexUpgradeDone
		}
		return false, codexUpgradeIncomplete
	}
	if shouldClose {
		defer h.close()
	}
	if testCodexAfterUpgradeOpen != nil {
		testCodexAfterUpgradeOpen(filePath)
	}

	if h.headerUnreadable {
		if ctx.Err() != nil || h.headerTransient {
			return false, codexUpgradeBlocked
		}
		if rep != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex unreadable header for %s: refusing upgrade and incremental append", filePath))
		}
		return false, codexUpgradeBlockedPermanent
	}

	prov, expectedID, hasExpectedID := ParseExactSessionURI(srcState.Source.SessionURI)
	if !hasExpectedID || prov != "codex" || expectedID == "" {
		if rep != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex invalid existing session URI for %s: %q", filePath, srcState.Source.SessionURI))
		}
		return false, codexUpgradeBlockedPermanent
	}
	var authorizedIDs []string
	if sess, sErr := st.GetSessionExact(ctx, srcState.Source.SessionURI); sErr != nil {
		if !errors.Is(sErr, sql.ErrNoRows) {
			return false, codexUpgradeBlocked
		}
	} else if sess != nil {
		authorizedIDs = ExtractAuthorizedNativeIDs(sess.CapabilitiesJSON)
	}
	authSt, authErr := h.classifyAuthorizedCanonical(ctx, expectedID, authorizedIDs, cache)
	if authErr != nil || authSt == codexCanonicalUnresolved {
		return false, codexUpgradeBlocked
	}
	if authSt != codexCanonicalMatch && authSt != codexCanonicalConfirmedDuplicate {
		if isLegacyMisattributedForkedCodexFile(ctx, h, filePath, expectedID, cache) {
			outcome := reattributeLegacyForkedCodexSource(ctx, st, h, filePath, srcState, rep)
			return outcome == codexUpgradeRepaired, outcome
		}
		// Deterministic identity mismatch (cross-session spoof or file outside CODEX_HOME):
		// refuse upgrade and append without wedging codex:jsonl:dirwatermark for other files.
		return false, codexUpgradeBlockedPermanent
	}

	retries := 0
	for {
		if ctx.Err() != nil {
			return progressed, codexUpgradeIncomplete
		}
		if srcState.SourceCursor <= 0 || (srcState.HasValidMarker && srcState.ValidUpgradeOffset == srcState.SourceCursor) {
			return progressed, codexUpgradeDone
		}
		snapshotCursor := srcState.SourceCursor
		if h.info.Size() < snapshotCursor {
			return progressed, codexUpgradeIncomplete
		}
		minOffset := int64(0)
		if srcState.HasValidMarker {
			minOffset = srcState.ValidUpgradeOffset
		}

		candidates, listErr := st.ListCodexUpgradeCandidateEvents(ctx, srcState.Source.SessionURI, filePath, minOffset, snapshotCursor, codexUpgradeEventBatchSize)
		if listErr != nil {
			return progressed, codexUpgradeIncomplete
		}

		if len(candidates) == 0 {
			_, commitErr := st.CommitCodexInPlaceUpgradeBatch(ctx, store.CodexUpgradeCommitReq{
				SourceID:           srcState.Source.SourceID,
				ExpectedSessionURI: srcState.Source.SessionURI,
				ExpectedLocator:    filePath,
				SnapshotCursor:     snapshotCursor,
				PrevMarker:         srcState.Marker,
				NextUpgradeOffset:  snapshotCursor,
				Updates:            nil,
			})
			if errors.Is(commitErr, store.ErrCodexUpgradeConflict) && retries < codexUpgradeMaxCASRetries {
				retries++
				fresh, rErr := st.GetCodexUpgradeSourceState(ctx, filePath)
				if rErr != nil {
					return progressed, codexUpgradeIncomplete
				}
				srcState = fresh
				continue
			}
			if commitErr != nil {
				return progressed, codexUpgradeIncomplete
			}
			return true, codexUpgradeDone
		}

		truncatedByLimit := len(candidates) == codexUpgradeEventBatchSize
		trimmedBoundaryOffset := int64(-1)
		if truncatedByLimit {
			lastOff := candidates[len(candidates)-1].RawOffset
			if candidates[0].RawOffset != lastOff {
				for len(candidates) > 0 && candidates[len(candidates)-1].RawOffset == lastOff {
					candidates = candidates[:len(candidates)-1]
				}
				trimmedBoundaryOffset = lastOff
			}
		}

		offsets := make([]int64, 0, len(candidates))
		seenOff := make(map[int64]struct{}, len(candidates))
		for _, ev := range candidates {
			if _, ok := seenOff[ev.RawOffset]; !ok {
				seenOff[ev.RawOffset] = struct{}{}
				offsets = append(offsets, ev.RawOffset)
			}
		}
		sibsMap, sibErr := st.ListTranscriptLineSiblings(ctx, srcState.Source.SessionURI, offsets)
		if sibErr != nil {
			return progressed, codexUpgradeIncomplete
		}

		updates := make([]store.CodexEventUpgrade, 0, len(candidates))
		lastLineEnd := minOffset
		skippedRows := 0
		advanceSkipped := func(ev store.TranscriptEvent, lineEnd int64) {
			skippedRows++
			if lineEnd > lastLineEnd {
				lastLineEnd = lineEnd
			} else if minNext := ev.RawOffset + 1; minNext > lastLineEnd {
				// Boundary could not be verified (e.g. corrupt/oversized RawLen):
				// advance only past ev.RawOffset so we never jump over subsequent valid rows.
				lastLineEnd = minNext
			}
		}

		for _, ev := range candidates {
			if ctx.Err() != nil {
				return progressed, codexUpgradeIncomplete
			}
			if ev.RawLen > maxRawHydrateBytes {
				advanceSkipped(ev, 0)
				continue
			}
			lineEnd, bErr := h.verifyLineBoundaries(ctx, ev.RawOffset, ev.RawLen)
			if bErr != nil {
				if errors.Is(bErr, ErrRawSourceChanged) {
					advanceSkipped(ev, 0)
					continue
				}
				return progressed, codexUpgradeIncomplete
			}
			rawBytes, rErr := h.readExactSlice(ctx, ev.RawOffset, ev.RawLen)
			if rErr != nil {
				if errors.Is(rErr, ErrRawSourceChanged) {
					advanceSkipped(ev, lineEnd)
					continue
				}
				return progressed, codexUpgradeIncomplete
			}
			trimmed := bytesTrimRightCRLF(rawBytes)
			var obj map[string]any
			if len(trimmed) == 0 || json.Unmarshal(trimmed, &obj) != nil {
				advanceSkipped(ev, lineEnd)
				continue
			}
			diskEvents := parseCodexLineEvents(obj, maxSnippetBytes)
			if len(diskEvents) == 0 {
				advanceSkipped(ev, lineEnd)
				continue
			}
			for i := range diskEvents {
				diskEvents[i].FilesTouched = normalizeFilesTouched(diskEvents[i].FilesTouched)
			}
			sibs := sibsMap[store.RawLineSiblingKey{RawFile: filePath, RawOffset: ev.RawOffset}]
			matched, ok := matchLineSiblingEvent(ev, sibs, diskEvents)
			if !ok {
				advanceSkipped(ev, lineEnd)
				continue
			}
			if (ev.Role != "" && matched.Role != "" && ev.Role != matched.Role) ||
				(ev.Kind != "" && matched.Kind != "" && ev.Kind != matched.Kind) ||
				(ev.ToolName != "" && ev.ToolName != matched.ToolName) ||
				(ev.TurnID != "" && matched.TurnID != "" && ev.TurnID != matched.TurnID) {
				advanceSkipped(ev, lineEnd)
				continue
			}

			expectedFiles := marshalFilesTouched(matched.FilesTouched)
			storedFiles := strings.TrimSpace(ev.FilesTouched)
			if ev.TextSnippet == matched.Text && storedFiles == expectedFiles {
				if lineEnd > lastLineEnd {
					lastLineEnd = lineEnd
				}
				continue
			}

			if !verifyCodexLegacyProjectionRow(ev, matched, obj, maxSnippetBytes) {
				advanceSkipped(ev, lineEnd)
				continue
			}

			updates = append(updates, store.CodexEventUpgrade{
				ID:              ev.ID,
				SessionURI:      ev.SessionURI,
				RawFile:         ev.RawFile,
				RawOffset:       ev.RawOffset,
				RawLen:          ev.RawLen,
				OldTextSnippet:  ev.TextSnippet,
				OldFilesTouched: ev.FilesTouched,
				NewTextSnippet:  matched.Text,
				NewFilesTouched: expectedFiles,
			})
			if lineEnd > lastLineEnd {
				lastLineEnd = lineEnd
			}
		}

		nextUpgradeOffset := snapshotCursor
		if trimmedBoundaryOffset >= 0 {
			nextUpgradeOffset = trimmedBoundaryOffset
		} else if truncatedByLimit {
			if lastLineEnd <= minOffset {
				return progressed, codexUpgradeIncomplete
			}
			if lastLineEnd < snapshotCursor {
				nextUpgradeOffset = lastLineEnd
			}
		}

		nUpdated, commitErr := st.CommitCodexInPlaceUpgradeBatch(ctx, store.CodexUpgradeCommitReq{
			SourceID:           srcState.Source.SourceID,
			ExpectedSessionURI: srcState.Source.SessionURI,
			ExpectedLocator:    filePath,
			SnapshotCursor:     snapshotCursor,
			PrevMarker:         srcState.Marker,
			NextUpgradeOffset:  nextUpgradeOffset,
			Updates:            updates,
		})
		if errors.Is(commitErr, store.ErrCodexUpgradeConflict) && retries < codexUpgradeMaxCASRetries {
			retries++
			fresh, rErr := st.GetCodexUpgradeSourceState(ctx, filePath)
			if rErr != nil {
				return progressed, codexUpgradeIncomplete
			}
			srcState = fresh
			continue
		}
		if commitErr != nil {
			return progressed, codexUpgradeIncomplete
		}
		progressed = true
		if rep != nil {
			rep.CodexEventsUpgraded += nUpdated
			if skippedRows > 0 {
				rep.Warnings = append(rep.Warnings, fmt.Sprintf("codex upgrade skipped %d mismatched legacy row(s) in %s", skippedRows, filePath))
			}
		}
		retries = 0
		fresh, rErr := st.GetCodexUpgradeSourceState(ctx, filePath)
		if rErr != nil {
			if nextUpgradeOffset >= snapshotCursor {
				return progressed, codexUpgradeDone
			}
			return progressed, codexUpgradeIncomplete
		}
		srcState = fresh
		if nextUpgradeOffset >= snapshotCursor && srcState.HasValidMarker && srcState.ValidUpgradeOffset == srcState.SourceCursor {
			return progressed, codexUpgradeDone
		}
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
