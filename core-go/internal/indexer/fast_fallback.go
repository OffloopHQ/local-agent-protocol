package indexer

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"sort"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// FastDiscoverRecentSessions reads recent session metadata directly from native harness
// SQLite databases (mode=ro) and newest Claude project JSONL headers in parallel (<50ms),
// enabling instant cold-start agents_list / agents ls without waiting for full indexing.
func FastDiscoverRecentSessions(ctx context.Context, f store.SessionFilter) ([]store.Session, int, map[string]int, error) {
	perDriverCap := f.Limit + f.Offset + 40
	if perDriverCap < 80 {
		perDriverCap = 80
	}
	if perDriverCap > 300 {
		perDriverCap = 300
	}

	wantDriver := strings.ToLower(strings.TrimSpace(f.Driver))
	matchDriver := func(d string) bool {
		return wantDriver == "" || wantDriver == d
	}

	var mu sync.Mutex
	var all []store.Session
	add := func(list []store.Session) {
		if len(list) == 0 {
			return
		}
		mu.Lock()
		all = append(all, list...)
		mu.Unlock()
	}

	var wg sync.WaitGroup
	if matchDriver("codex") {
		wg.Add(1)
		go func() {
			defer wg.Done()
			add(fastDiscoverCodex(ctx, perDriverCap))
		}()
	}
	if matchDriver("antigravity") {
		wg.Add(1)
		go func() {
			defer wg.Done()
			add(fastDiscoverAntigravity(ctx, perDriverCap))
		}()
	}
	if matchDriver("opencode") {
		wg.Add(1)
		go func() {
			defer wg.Done()
			add(fastDiscoverOpenCode(ctx, perDriverCap))
		}()
	}
	if matchDriver("claude-code") {
		wg.Add(1)
		go func() {
			defer wg.Done()
			add(fastDiscoverClaude(ctx, perDriverCap))
		}()
	}
	if matchDriver("deepseek-harness") {
		wg.Add(1)
		go func() {
			defer wg.Done()
			add(fastDiscoverDeepSeekHarness(ctx, perDriverCap))
		}()
	}
	wg.Wait()

	// Deduplicate by session_uri keeping newest updated_at.
	dedup := make(map[string]store.Session, len(all))
	for _, s := range all {
		if prev, ok := dedup[s.SessionURI]; !ok || s.UpdatedAt > prev.UpdatedAt {
			dedup[s.SessionURI] = s
		}
	}

	cwdSub := strings.ToLower(strings.TrimSpace(f.CwdSubstring))
	filtered := make([]store.Session, 0, len(dedup))
	byDriver := map[string]int{}
	for _, s := range dedup {
		isActive := s.Status == "starting" || s.Status == "idle" || s.Status == "running" || s.Status == "blocked"
		if !f.IncludeAll && !isActive {
			continue
		}
		if f.IncludeAll && !f.IncludeSubagents && !isActive && strings.Contains(s.CapabilitiesJSON, `"isSubagent":true`) {
			continue
		}
		if wantDriver != "" && strings.ToLower(s.Driver) != wantDriver {
			continue
		}
		if cwdSub != "" && !strings.Contains(strings.ToLower(s.Cwd), cwdSub) {
			continue
		}
		if f.UpdatedAfterMs > 0 && s.UpdatedAt < f.UpdatedAfterMs {
			continue
		}
		filtered = append(filtered, s)
		byDriver[s.Driver]++
	}

	sort.Slice(filtered, func(i, j int) bool {
		if f.PinActiveFirst {
			ai := filtered[i].Status == "running" || filtered[i].Status == "starting"
			aj := filtered[j].Status == "running" || filtered[j].Status == "starting"
			if ai != aj {
				return ai
			}
		}
		if filtered[i].UpdatedAt != filtered[j].UpdatedAt {
			return filtered[i].UpdatedAt > filtered[j].UpdatedAt
		}
		return filtered[i].SessionURI < filtered[j].SessionURI
	})

	total := len(filtered)
	start := f.Offset
	if start < 0 {
		start = 0
	}
	if start > total {
		start = total
	}
	end := total
	if f.Limit > 0 && start+f.Limit < end {
		end = start + f.Limit
	}
	return filtered[start:end], total, byDriver, nil
}

func fastDiscoverCodex(ctx context.Context, limit int) []store.Session {
	home := CodexHome()
	if home == "" {
		return nil
	}
	dbPath := findNewestCodexStateDB(home)
	if dbPath == "" {
		return fastDiscoverCodexJSONL(ctx, home, limit)
	}
	writerLocks, _ := probeCodexWriterLocks(home)
	loaded := loadCodexLoadedThreads(home)

	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(1500)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil
	}
	defer db.Close()

	colSet, err := sqliteTableColumns(ctx, db, "threads")
	if err != nil || !colSet["id"] {
		return nil
	}
	desired := []string{"id", "rollout_path", "cwd", "title", "archived", "git_branch", "git_origin_url", "agent_path", "source", "originator", "updated_at", "updated_at_ms", "created_at", "first_user_message"}
	var cols []string
	for _, c := range desired {
		if colSet[c] {
			cols = append(cols, c)
		}
	}
	orderCol := "updated_at"
	if colSet["updated_at_ms"] {
		orderCol = "updated_at_ms"
	} else if !colSet["updated_at"] {
		orderCol = "rowid"
	}
	query := fmt.Sprintf("SELECT %s FROM threads ORDER BY %s DESC LIMIT ?", strings.Join(cols, ", "), orderCol)
	rows, err := db.QueryContext(ctx, query, limit)
	if err != nil {
		return nil
	}
	defer rows.Close()

	var out []store.Session
	for rows.Next() {
		rawVals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range rawVals {
			ptrs[i] = &rawVals[i]
		}
		if rows.Scan(ptrs...) != nil {
			continue
		}
		m := make(map[string]any, len(cols))
		for i, c := range cols {
			m[c] = rawVals[i]
		}
		id := sqliteAnyToString(m["id"])
		if id == "" {
			continue
		}
		rolloutPath := sqliteAnyToString(m["rollout_path"])
		status, ownership, lifecycleState, statusSource := resolveCodexLiveState(id, rolloutPath, writerLocks, loaded)
		updatedAt := parseTimestampMs(m["updated_at_ms"], parseTimestampMs(m["updated_at"], parseTimestampMs(m["created_at"], time.Now().UnixMilli())))
		caps := map[string]any{
			"lifecycleState": lifecycleState,
			"statusSource":   statusSource,
		}
		if v := sqliteAnyToString(m["title"]); v != "" {
			caps["title"] = v
		}
		if v := sqliteAnyToString(m["first_user_message"]); v != "" {
			caps["preview"] = truncateSnippet(v, 300)
		}
		if rolloutPath != "" {
			caps["rolloutPath"] = rolloutPath
		}
		if v := sqliteAnyToString(m["originator"]); v != "" {
			caps["surface"] = v
		}
		if sqliteAnyToBool(m["archived"]) {
			caps["archived"] = true
		}
		capsJSON := "{}"
		if len(caps) > 0 {
			if b, err := json.Marshal(caps); err == nil {
				capsJSON = string(b)
			}
		}
		out = append(out, store.Session{
			SessionURI:       "lap://codex/" + id,
			Driver:           "codex",
			Path:             sqliteAnyToString(m["agent_path"]),
			Ownership:        ownership,
			Cwd:              sqliteAnyToString(m["cwd"]),
			GitRepo:          sqliteAnyToString(m["git_origin_url"]),
			GitBranch:        sqliteAnyToString(m["git_branch"]),
			Status:           status,
			CapabilitiesJSON: capsJSON,
			UpdatedAt:        updatedAt,
		})
	}
	return out
}

func peekCodexJSONLHeader(fp string) (id, cwd string) {
	id, cwd, _ = peekCodexJSONLHeaderCtx(context.Background(), fp)
	return id, cwd
}

// peekCodexJSONLHeaderCtx inspects only `type == "session_meta"` records (matching
// formal Codex indexing) using bounded, context-cancellable reads so ordinary message
// or tool_call payload IDs can never impersonate a session ID.
// unreadable is true when an oversized record or cancellation prevented verifying the header.
func peekCodexJSONLHeaderCtx(ctx context.Context, fp string) (id, cwd string, unreadable bool) {
	f, _, err := openRegularFileNonBlocking(fp)
	if err != nil {
		return "", "", false
	}
	defer f.Close()
	return peekCodexJSONLHeaderFromReader(ctx, f)
}

type codexJSONLHeaderMeta struct {
	ID            string
	Cwd           string
	AncestorIDs   map[string]struct{}
	CopiedMetaIDs map[string]struct{}
	Unreadable    bool
	TransientErr  bool
}

func codexSessionMetaAncestorIDs(meta map[string]any) []string {
	if meta == nil {
		return nil
	}
	var out []string
	add := func(v string) {
		v = strings.TrimSpace(v)
		if v == "" {
			return
		}
		for _, prev := range out {
			if prev == v {
				return
			}
		}
		out = append(out, v)
	}
	add(stringFromMap(meta, "forked_from_id"))
	add(stringFromMap(meta, "parent_thread_id"))
	if src, ok := meta["source"].(map[string]any); ok {
		if sub, ok := src["subagent"].(map[string]any); ok {
			add(stringFromMap(sub, "parent_thread_id"))
			if ts, ok := sub["thread_spawn"].(map[string]any); ok {
				add(stringFromMap(ts, "parent_thread_id"))
			}
		}
	}
	return out
}

func peekCodexJSONLHeaderMetaCtx(ctx context.Context, fp string) codexJSONLHeaderMeta {
	f, _, err := openRegularFileNonBlocking(fp)
	if err != nil {
		return codexJSONLHeaderMeta{}
	}
	defer f.Close()
	return peekCodexJSONLHeaderMetaFromReader(ctx, f)
}

func peekCodexJSONLHeaderMetaFromReader(ctx context.Context, src io.Reader) codexJSONLHeaderMeta {
	var out codexJSONLHeaderMeta
	r := bufio.NewReaderSize(src, 32*1024)
	var headerDrained int64
	headerCap := headerOversizedDrainCapBytes
	if sourceOversizedDrainCapBytes < headerCap {
		headerCap = sourceOversizedDrainCapBytes
	}
headerLoop:
	for i := 0; i < maxHeaderSkipLines; i++ {
		var (
			trimmed    []byte
			rawByteLen int64
			status     boundedLineStatus
			readErr    error
		)
		if out.ID == "" {
			rem := headerCap - headerDrained
			if rem < 0 {
				rem = 0
			}
			lineCap := oversizedLineSkipCapBytes
			if rem < lineCap {
				lineCap = rem
			}
			trimmed, rawByteLen, _, status, readErr = readBoundedLineClassified(ctx, r, maxRawHydrateBytes, lineCap, classifyOversizedCodexCompacted)
		} else {
			trimmed, rawByteLen, _, status, readErr = readBoundedLineClassified(ctx, r, maxRawHydrateBytes, 0, nil)
		}
		if ctx != nil && ctx.Err() != nil {
			out.Unreadable = true
			out.TransientErr = true
			return out
		}
		switch status {
		case lineOversizedSkipped:
			headerDrained += rawByteLen
			if readErr != nil && errors.Is(readErr, io.EOF) {
				break headerLoop
			}
			continue
		case lineOK:
			// handled below
		case lineOversizedIncomplete:
			if out.ID != "" {
				return out
			}
			out.Unreadable = true
			out.TransientErr = true
			return out
		default:
			if out.ID != "" {
				return out
			}
			out.Unreadable = true
			if readErr != nil && !errors.Is(readErr, io.EOF) && !isPermanentSourceReadErr(readErr) {
				out.TransientErr = true
			}
			return out
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			if out.ID != "" {
				return out
			}
			out.Unreadable = true
			if !isPermanentSourceReadErr(readErr) {
				out.TransientErr = true
			}
			return out
		}
		trimmed = bytes.TrimSpace(trimmed)
		if len(trimmed) > 0 && trimmed[0] == '{' {
			var obj map[string]any
			if json.Unmarshal(trimmed, &obj) == nil {
				if strings.EqualFold(stringFromMap(obj, "type"), "session_meta") {
					meta, _ := obj["payload"].(map[string]any)
					if meta == nil {
						meta = obj
					}
					lineID := stringFromMap(meta, "id", "session_id", "sessionId", "thread_id")
					if out.ID == "" {
						out.ID = lineID
						if out.Cwd == "" {
							out.Cwd = stringFromMap(meta, "cwd")
						}
						for _, anc := range codexSessionMetaAncestorIDs(meta) {
							if anc != out.ID {
								if out.AncestorIDs == nil {
									out.AncestorIDs = make(map[string]struct{})
								}
								out.AncestorIDs[anc] = struct{}{}
							}
						}
						if out.ID != "" && len(out.AncestorIDs) == 0 {
							return out
						}
					} else {
						if _, isAnc := out.AncestorIDs[lineID]; isAnc {
							if out.CopiedMetaIDs == nil {
								out.CopiedMetaIDs = make(map[string]struct{})
							}
							out.CopiedMetaIDs[lineID] = struct{}{}
							for _, anc := range codexSessionMetaAncestorIDs(meta) {
								if anc != out.ID {
									out.AncestorIDs[anc] = struct{}{}
								}
							}
						} else if lineID != "" && lineID != out.ID {
							break
						}
					}
				} else if out.ID != "" {
					break
				}
			} else if out.ID != "" {
				break
			}
		} else if out.ID != "" && len(trimmed) > 0 {
			break
		}
		if readErr != nil {
			break
		}
	}
	return out
}

func peekCodexJSONLHeaderFromReader(ctx context.Context, src io.Reader) (id, cwd string, unreadable bool) {
	hdr := peekCodexJSONLHeaderMetaFromReader(ctx, src)
	return hdr.ID, hdr.Cwd, hdr.Unreadable
}

func fastDiscoverCodexJSONL(ctx context.Context, codexHome string, limit int) []store.Session {
	files := collectFiles(filepath.Join(codexHome, "sessions"), ".jsonl", limit)
	if len(files) == 0 {
		return nil
	}
	writerLocks, _ := probeCodexWriterLocks(codexHome)
	loaded := loadCodexLoadedThreads(codexHome)
	var out []store.Session
	seen := map[string]struct{}{}
	for _, fp := range files {
		if ctx != nil && ctx.Err() != nil {
			break
		}
		fi, statErr := os.Stat(fp)
		if statErr != nil || fi.IsDir() {
			continue
		}
		id, cwd, unreadable := peekCodexJSONLHeaderCtx(ctx, fp)
		if id == "" {
			if unreadable {
				continue
			}
			id = deriveCodexFilenameSessionID(fp)
		}
		uri := "lap://codex/" + id
		if _, dup := seen[uri]; dup {
			continue
		}
		seen[uri] = struct{}{}
		status, ownership, lifecycleState, statusSource := resolveCodexLiveState(id, fp, writerLocks, loaded)
		capsJSON := "{}"
		if b, err := json.Marshal(map[string]any{
			"rolloutPath":    fp,
			"lifecycleState": lifecycleState,
			"statusSource":   statusSource,
		}); err == nil {
			capsJSON = string(b)
		}
		out = append(out, store.Session{
			SessionURI:       uri,
			Driver:           "codex",
			Ownership:        ownership,
			Status:           status,
			Cwd:              cwd,
			CapabilitiesJSON: capsJSON,
			UpdatedAt:        fi.ModTime().UnixMilli(),
		})
	}
	return out
}

func fastDiscoverAntigravity(ctx context.Context, limit int) []store.Session {
	roots := AntigravityRoots()
	if len(roots) == 0 {
		return nil
	}
	nowMs := time.Now().UnixMilli()
	var out []store.Session
	for _, root := range roots {
		dbPath := filepath.Join(root.Dir, "conversation_summaries.db")
		if _, err := os.Stat(dbPath); err != nil {
			continue
		}
		dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(1500)", dbPath)
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			continue
		}
		colSet, err := sqliteTableColumns(ctx, db, "conversation_summaries")
		if err != nil || !colSet["conversation_id"] {
			_ = db.Close()
			continue
		}
		parentMap := loadAntigravityParents(ctx, db)
		desired := []string{"conversation_id", "title", "preview", "last_modified_time", "workspace_uris", "status", "source", "parent_conversation_id", "not_fully_idle", "killed"}
		var cols []string
		for _, c := range desired {
			if colSet[c] {
				cols = append(cols, c)
			}
		}
		q := "SELECT " + strings.Join(cols, ", ") + " FROM conversation_summaries"
		if colSet["last_modified_time"] {
			q += " ORDER BY last_modified_time DESC"
		}
		q += " LIMIT ?"
		rows, err := db.QueryContext(ctx, q, limit)
		if err != nil {
			_ = db.Close()
			continue
		}
		for rows.Next() {
			rawVals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range rawVals {
				ptrs[i] = &rawVals[i]
			}
			if rows.Scan(ptrs...) != nil {
				continue
			}
			m := make(map[string]any, len(cols))
			for i, c := range cols {
				m[c] = rawVals[i]
			}
			convID := sqliteAnyToString(m["conversation_id"])
			if convID == "" {
				continue
			}
			source := sqliteAnyToString(m["source"])
			_, transcriptPath, isShadow := antigravityCanonicalRootFor(convID, source, root)
			if isShadow {
				continue
			}
			updatedAt := parseAntigravityTime(m["last_modified_time"], nowMs)
			pid := sqliteAnyToString(m["parent_conversation_id"])
			if pid == "" {
				pid = parentMap[convID]
			}
			status, ownership, lifecycleState, statusSource := resolveAntigravityLifecycle(
				root.Surface,
				strings.ToUpper(strings.TrimSpace(sqliteAnyToString(m["status"]))),
				sqliteAnyToBool(m["killed"]),
				sqliteAnyToBool(m["not_fully_idle"]),
				pid != "",
				transcriptPath,
			)
			caps := map[string]any{
				"surface":        root.Surface,
				"transcriptPath": transcriptPath,
				"lifecycleState": lifecycleState,
				"statusSource":   statusSource,
			}
			if v := sqliteAnyToString(m["title"]); v != "" {
				caps["title"] = v
			}
			if v := sqliteAnyToString(m["preview"]); v != "" {
				caps["preview"] = truncateSnippet(v, 300)
			}
			if source != "" {
				caps["source"] = source
			}
			if pid != "" {
				caps["isSubagent"] = true
				caps["parentUri"] = "lap://antigravity/" + pid
			}
			capsJSON := "{}"
			if b, err := json.Marshal(caps); err == nil {
				capsJSON = string(b)
			}
			out = append(out, store.Session{
				SessionURI:       "lap://antigravity/" + convID,
				Driver:           "antigravity",
				Ownership:        ownership,
				Cwd:              extractAntigravityCwd(sqliteAnyToString(m["workspace_uris"])),
				Status:           status,
				CapabilitiesJSON: capsJSON,
				UpdatedAt:        updatedAt,
			})
		}
		_ = rows.Close()
		_ = db.Close()
	}
	return out
}

func fastDiscoverOpenCode(ctx context.Context, limit int) []store.Session {
	dataDir := OpenCodeDataDir()
	if dataDir == "" {
		return nil
	}
	dbPath := filepath.Join(dataDir, "opencode.db")
	if _, err := os.Stat(dbPath); err != nil {
		return nil
	}
	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(1500)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil
	}
	defer db.Close()

	colSet, err := sqliteTableColumns(ctx, db, "session_v2")
	if err != nil || !colSet["id"] {
		return nil
	}
	desired := []string{"id", "parent_id", "directory", "title", "model", "time_updated", "time_created", "time_archived"}
	var cols []string
	for _, c := range desired {
		if colSet[c] {
			cols = append(cols, c)
		}
	}
	q := "SELECT " + strings.Join(cols, ", ") + " FROM session_v2"
	if colSet["time_updated"] {
		q += " ORDER BY time_updated DESC"
	}
	q += " LIMIT ?"
	rows, err := db.QueryContext(ctx, q, limit)
	if err != nil {
		return nil
	}
	defer rows.Close()

	var out []store.Session
	for rows.Next() {
		rawVals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range rawVals {
			ptrs[i] = &rawVals[i]
		}
		if rows.Scan(ptrs...) != nil {
			continue
		}
		m := make(map[string]any, len(cols))
		for i, c := range cols {
			m[c] = rawVals[i]
		}
		id := sqliteAnyToString(m["id"])
		if id == "" {
			continue
		}
		updatedAt := sqliteAnyToInt64(m["time_updated"])
		if updatedAt == 0 {
			updatedAt = sqliteAnyToInt64(m["time_created"])
		}
		if updatedAt > 0 {
			updatedAt = normalizeEpochMs(updatedAt)
		} else {
			updatedAt = time.Now().UnixMilli()
		}
		caps := map[string]any{}
		if v := sqliteAnyToString(m["title"]); v != "" {
			caps["title"] = v
		}
		if v := sqliteAnyToString(m["parent_id"]); v != "" {
			caps["isSubagent"] = true
			caps["parentSessionUri"] = "lap://opencode/" + v
		}
		capsJSON := "{}"
		if len(caps) > 0 {
			if b, err := json.Marshal(caps); err == nil {
				capsJSON = string(b)
			}
		}
		out = append(out, store.Session{
			SessionURI:       "lap://opencode/" + id,
			Driver:           "opencode",
			Ownership:        "observed",
			Cwd:              sqliteAnyToString(m["directory"]),
			Status:           "stopped",
			CapabilitiesJSON: capsJSON,
			UpdatedAt:        updatedAt,
		})
	}
	return out
}

func fastDiscoverClaude(ctx context.Context, limit int) []store.Session {
	home := ClaudeHome()
	if home == "" {
		return nil
	}
	projRoot := filepath.Join(home, "projects")
	projDirs, err := os.ReadDir(projRoot)
	if err != nil {
		return nil
	}
	type dirInfo struct {
		path  string
		mtime int64
	}
	dirs := make([]dirInfo, 0, len(projDirs))
	for _, d := range projDirs {
		if ctx.Err() != nil {
			return nil
		}
		if !d.IsDir() {
			continue
		}
		if fi, err := d.Info(); err == nil {
			dirs = append(dirs, dirInfo{path: filepath.Join(projRoot, d.Name()), mtime: fi.ModTime().UnixMilli()})
		}
	}
	sort.Slice(dirs, func(i, j int) bool { return dirs[i].mtime > dirs[j].mtime })

	var files []fileWithMtime
	maxDirs := 40
	if len(dirs) < maxDirs {
		maxDirs = len(dirs)
	}
	for _, d := range dirs[:maxDirs] {
		if ctx.Err() != nil {
			return nil
		}
		entries, err := os.ReadDir(d.path)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if ctx.Err() != nil {
				return nil
			}
			if e.IsDir() || !strings.HasSuffix(strings.ToLower(e.Name()), ".jsonl") {
				continue
			}
			if fi, err := e.Info(); err == nil {
				files = append(files, fileWithMtime{
					path:    filepath.Join(d.path, e.Name()),
					mtimeMs: fi.ModTime().UnixMilli(),
				})
			}
		}
	}
	sort.Slice(files, func(i, j int) bool { return files[i].mtimeMs > files[j].mtimeMs })
	if len(files) > limit {
		files = files[:limit]
	}

	out := make([]store.Session, 0, len(files))
	for _, f := range files {
		if ctx.Err() != nil {
			return nil
		}
		if sess := readClaudeJSONLHeaderMetaCtx(ctx, f.path, f.mtimeMs); sess != nil {
			out = append(out, *sess)
		}
	}
	return out
}

// FallbackSearchResult holds hits from direct disk fallback search along with
// the scanner mode and whether any scanned file stopped early due to a rejected
// oversized record, drain budget ceiling, or unreadable tail.
type FallbackSearchResult struct {
	Hits       []store.SearchHit
	Mode       string
	Incomplete bool
}

// FallbackSearchTranscripts searches local harness transcript files directly (via ripgrep when
// available, or a bounded parallel Go scanner fallback) so sessions_search / agents search
// returns instant hits even while the cold SQLite FTS5 index is still building in the background.
func FallbackSearchTranscripts(ctx context.Context, opts store.SearchOpts) ([]store.SearchHit, string, error) {
	res, err := FallbackSearchTranscriptsWithReport(ctx, opts)
	return res.Hits, res.Mode, err
}

// FallbackSearchTranscriptsWithReport executes FallbackSearchTranscripts and also
// reports whether any candidate file scan was truncated by a rejected oversized
// record or drain budget limit (cleanly skipped Codex compacted lines do NOT set Incomplete).
func FallbackSearchTranscriptsWithReport(ctx context.Context, opts store.SearchOpts) (FallbackSearchResult, error) {
	q := strings.TrimSpace(opts.Query)
	if q == "" {
		return FallbackSearchResult{Mode: "live_scan_fallback"}, nil
	}
	limit := opts.Limit
	if limit <= 0 {
		limit = 15
	}
	maxPerSession := opts.MaxHitsPerSession
	if maxPerSession <= 0 && opts.SessionURI == "" {
		maxPerSession = 3
	}

	roots := fallbackSearchRoots(opts.Driver, opts.Drivers)
	if len(roots) == 0 {
		return FallbackSearchResult{Mode: "live_scan_fallback"}, nil
	}

	// Tier A: ripgrep fast path (searches GBs of JSONL in ~40-150ms).
	if rgBin, err := exec.LookPath("rg"); err == nil {
		hits, incomplete, rgErr := fallbackSearchWithRipgrep(ctx, rgBin, roots, q, opts, limit, maxPerSession)
		if rgErr == nil {
			return FallbackSearchResult{Hits: hits, Mode: "live_ripgrep_fallback", Incomplete: incomplete}, nil
		}
	}

	// Tier B: pure-Go parallel streaming scanner over newest JSONL files.
	hits, incomplete := fallbackSearchGoScan(ctx, roots, q, opts, limit, maxPerSession)
	return FallbackSearchResult{Hits: hits, Mode: "live_scan_fallback", Incomplete: incomplete}, nil
}

type fallbackRoot struct {
	driver string
	dir    string
}

// HasReadableFallbackRoots reports whether at least one local provider transcript
// root exists on disk for the requested drivers (or any supported provider when empty).
func HasReadableFallbackRoots(drivers []string) bool {
	return len(fallbackSearchRoots("", drivers)) > 0
}

func fallbackSearchRoots(driverFilter string, drivers []string) []fallbackRoot {
	allowed := map[string]bool{}
	if d := NormalizeDriverName(driverFilter); d != "" {
		allowed[d] = true
	}
	for _, raw := range drivers {
		if d := NormalizeDriverName(raw); d != "" {
			allowed[d] = true
		}
	}
	match := func(d string) bool { return len(allowed) == 0 || allowed[d] }

	var roots []fallbackRoot
	addIfExists := func(driver, dir string) {
		if dir == "" {
			return
		}
		if fi, err := os.Stat(dir); err == nil && fi.IsDir() {
			roots = append(roots, fallbackRoot{driver: driver, dir: dir})
		}
	}

	if match("codex") {
		if h := CodexHome(); h != "" {
			addIfExists("codex", filepath.Join(h, "sessions"))
			addIfExists("codex", filepath.Join(h, "archived_sessions"))
		}
	}
	if match("claude-code") {
		if h := ClaudeHome(); h != "" {
			addIfExists("claude-code", filepath.Join(h, "projects"))
		}
	}
	if match("claude-cowork") {
		if app := ClaudeAppSupport(); app != "" {
			addIfExists("claude-cowork", filepath.Join(app, "local-agent-mode-sessions"))
		}
	}
	if match("antigravity") {
		for _, r := range AntigravityRoots() {
			addIfExists("antigravity", filepath.Join(r.Dir, "brain"))
		}
	}
	if match("deepseek-harness") {
		if h := DeepSeekHarnessHome(); h != "" {
			addIfExists("deepseek-harness", filepath.Join(h, "sessions"))
		}
	}
	return roots
}

func fallbackSearchWithRipgrep(ctx context.Context, rgBin string, roots []fallbackRoot, query string, opts store.SearchOpts, limit, maxPerSession int) ([]store.SearchHit, bool, error) {
	rgCtx, cancel := context.WithTimeout(ctx, 1800*time.Millisecond)
	defer cancel()

	// Strip wrapping FTS5 quotes if caller passed `"foo bar"`.
	needle := strings.Trim(query, `"`)
	needleLower := bytes.ToLower([]byte(needle))
	if len(needleLower) == 0 {
		return []store.SearchHit{}, false, nil
	}

	// Use ripgrep purely as a fast candidate file pre-filter (--files-with-matches) so
	// metadata matches never consume per-file match quotas and final event matching +
	// 1-based Seq numbering share the exact same single-pass parser as pure-Go scan.
	args := []string{
		"--files-with-matches",
		"--hidden",
		"--no-ignore",
		"--ignore-case",
		"--fixed-strings",
		"--max-filesize", "20M",
		"--glob", "*.jsonl",
		"--",
		needle,
	}
	for _, r := range roots {
		args = append(args, r.dir)
	}

	cmd := exec.CommandContext(rgCtx, rgBin, args...)
	out, err := cmd.Output()
	if err != nil {
		// Exit code 1 means "no matches", not an execution failure.
		if exitErr, ok := err.(*exec.ExitError); ok && exitErr.ExitCode() == 1 {
			return []store.SearchHit{}, false, nil
		}
		if len(out) == 0 {
			return nil, false, err
		}
	}

	type cand struct {
		path  string
		mtime int64
	}
	var files []cand
	sc := bufio.NewScanner(bytes.NewReader(out))
	sc.Buffer(make([]byte, 32*1024), 256*1024)
	for sc.Scan() {
		if ctx.Err() != nil {
			break
		}
		fp := strings.TrimSpace(sc.Text())
		if fp == "" {
			continue
		}
		fi, sErr := os.Stat(fp)
		if sErr != nil || !fi.Mode().IsRegular() {
			continue
		}
		files = append(files, cand{path: fp, mtime: fi.ModTime().UnixMilli()})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].mtime > files[j].mtime })

	perSession := map[string]int{}
	var hits []store.SearchHit
	anyIncomplete := false
	for _, f := range files {
		if ctx.Err() != nil || len(hits) >= limit {
			break
		}
		driver, uri, unreadable := deriveSessionFromFallbackPath(ctx, f.path, roots)
		if unreadable {
			anyIncomplete = true
		}
		if driver == "" || uri == "" {
			continue
		}
		if opts.SessionURI != "" && uri != opts.SessionURI && !strings.HasSuffix(uri, "/"+opts.SessionURI) {
			continue
		}
		if maxPerSession > 0 && perSession[uri] >= maxPerSession {
			continue
		}
		remaining := maxPerSession - perSession[uri]
		if maxPerSession <= 0 {
			remaining = limit - len(hits)
		}
		fileHits, fileIncomplete := scanFallbackFileEventsWithStatus(ctx, driver, uri, f.path, needleLower, remaining)
		if fileIncomplete {
			anyIncomplete = true
		}
		for _, h := range fileHits {
			if len(hits) >= limit {
				break
			}
			if maxPerSession > 0 && perSession[uri] >= maxPerSession {
				break
			}
			perSession[uri]++
			hits = append(hits, h)
		}
	}
	return hits, anyIncomplete, nil
}

// scanFallbackFileEvents streams a single JSONL file once using bounded, context-aware
// line reads and ParseDiskLineEvents so both ripgrep and pure-Go fallback produce
// identical 1-based event Seq values matching LoadTranscriptEventsPageFromDisk.
func scanFallbackFileEvents(ctx context.Context, driver, uri, filePath string, needleLower []byte, maxHits int) []store.SearchHit {
	hits, _ := scanFallbackFileEventsWithStatus(ctx, driver, uri, filePath, needleLower, maxHits)
	return hits
}

type codexSessionMetaChecker struct {
	expectedID       string
	primarySeen      bool
	allowedAncestors map[string]struct{}
}

// checkLine verifies that any Codex session_meta record encountered while scanning
// a file from disk is consistent with expectedID (or a declared forked-subagent
// ancestor chain). Decodes JSON directly (never relying on raw-byte substring
// pre-filters that Unicode escapes such as \u0073ession_meta could bypass) so
// Sync, Disk Read, and Disk Search enforce identical identity rules.
func (c *codexSessionMetaChecker) checkLine(trimmed []byte) bool {
	if c == nil || c.expectedID == "" || len(trimmed) == 0 {
		return true
	}
	var obj map[string]any
	if json.Unmarshal(trimmed, &obj) != nil {
		return true
	}
	if !strings.EqualFold(stringFromMap(obj, "type"), "session_meta") {
		return true
	}
	meta, _ := obj["payload"].(map[string]any)
	if meta == nil {
		meta = obj
	}
	id := stringFromMap(meta, "id", "session_id", "sessionId", "thread_id")
	ancestors := codexSessionMetaAncestorIDs(meta)
	if id != "" && id != c.expectedID {
		if _, ok := c.allowedAncestors[id]; !ok {
			return false
		}
	}
	if id != "" && id == c.expectedID {
		c.primarySeen = true
	}
	for _, anc := range ancestors {
		if anc != c.expectedID {
			if c.allowedAncestors == nil {
				c.allowedAncestors = make(map[string]struct{})
			}
			c.allowedAncestors[anc] = struct{}{}
		}
	}
	return true
}

func scanFallbackFileEventsWithStatus(ctx context.Context, driver, uri, filePath string, needleLower []byte, maxHits int) ([]store.SearchHit, bool) {
	if maxHits <= 0 || len(needleLower) == 0 {
		return nil, false
	}
	f, _, err := openRegularFileNonBlocking(filePath)
	if err != nil {
		return nil, !errors.Is(err, ErrRawSourceMissing)
	}
	defer f.Close()

	normDrv := NormalizeDriverName(driver)
	isCodex := normDrv == "codex"
	var codexMetaCheck *codexSessionMetaChecker
	if isCodex {
		prov, expectedID, ok := ParseExactSessionURI(uri)
		if !ok || prov != "codex" || expectedID == "" {
			return nil, true
		}
		codexMetaCheck = &codexSessionMetaChecker{expectedID: expectedID}
	}
	sc := newJSONLStreamScanner(ctx, f, 0, isCodex, codexMetaCheck)
	eventSeq := 0
	var out []store.SearchHit
	for {
		ln, ok := sc.Next()
		if !ok {
			break
		}
		if normDrv == "claude-code" || normDrv == "claude-cowork" {
			if _, expectedID, ok := ParseExactSessionURI(uri); ok && !claudeRecordSessionMatches(filePath, expectedID, ln.Data) {
				return out, false
			}
		}
		parsed, pErr := ParseDiskLineEvents(driver, ln.Data)
		if pErr != nil || len(parsed) == 0 {
			continue
		}
		for _, pe := range parsed {
			eventSeq++
			if !bytes.Contains(bytes.ToLower([]byte(pe.Text)), needleLower) {
				continue
			}
			snip := truncateSnippet(pe.Text, 260)
			if snip == "" {
				continue
			}
			out = append(out, store.SearchHit{
				TranscriptEvent: store.TranscriptEvent{
					SessionURI:   uri,
					TurnID:       pe.TurnID,
					Seq:          eventSeq,
					Role:         pe.Role,
					Kind:         pe.Kind,
					ToolName:     pe.ToolName,
					FilesTouched: marshalFilesTouched(pe.FilesTouched),
					TextSnippet:  snip,
					RawFile:      filePath,
					RawOffset:    ln.RawOffset,
					RawLen:       ln.RawLen,
				},
				Driver: driver,
			})
			if len(out) >= maxHits {
				if err := sc.VerifyRemainingCodexIdentity(); err != nil {
					return nil, true
				}
				return out, false
			}
		}
	}

	switch sc.stop {
	case scanStopEOF:
		return out, false
	case scanStopIdentityConflict:
		return nil, true
	case scanStopTruncatedTail:
		if codexMetaCheck != nil && !codexMetaCheck.primarySeen {
			return nil, true
		}
		return out, false
	default:
		if codexMetaCheck != nil && !codexMetaCheck.primarySeen {
			return nil, true
		}
		return out, true
	}
}

func fallbackSearchGoScan(ctx context.Context, roots []fallbackRoot, query string, opts store.SearchOpts, limit, maxPerSession int) ([]store.SearchHit, bool) {
	needle := bytes.ToLower([]byte(strings.Trim(query, `"`)))
	if len(needle) == 0 {
		return nil, false
	}

	type cand struct {
		driver string
		path   string
		mtime  int64
	}
	var files []cand
	for _, r := range roots {
		_ = filepath.WalkDir(r.dir, func(p string, d os.DirEntry, err error) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil {
				return nil
			}
			if d.IsDir() {
				if r.driver == "claude-cowork" {
					switch strings.ToLower(d.Name()) {
					case "skills-plugin", "rpm", "fonts", "outputs", "node_modules", ".git":
						return filepath.SkipDir
					}
				}
				return nil
			}
			if !strings.HasSuffix(strings.ToLower(d.Name()), ".jsonl") {
				return nil
			}
			if fi, statErr := d.Info(); statErr == nil && fi.Mode().IsRegular() && fi.Size() <= 20*1024*1024 {
				files = append(files, cand{driver: r.driver, path: p, mtime: fi.ModTime().UnixMilli()})
			}
			return nil
		})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].mtime > files[j].mtime })
	if len(files) > 120 {
		files = files[:120]
	}

	workers := goruntime.NumCPU()
	if workers > 6 {
		workers = 6
	}
	if workers < 1 {
		workers = 1
	}

	jobs := make(chan cand, len(files))
	for _, f := range files {
		jobs <- f
	}
	close(jobs)

	var mu sync.Mutex
	var hits []store.SearchHit
	perSession := map[string]int{}
	anyIncomplete := false

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for c := range jobs {
				if ctx.Err() != nil {
					return
				}
				mu.Lock()
				done := len(hits) >= limit
				mu.Unlock()
				if done {
					return
				}
				driver, uri, unreadable := deriveSessionFromFallbackPath(ctx, c.path, roots)
				if unreadable {
					mu.Lock()
					anyIncomplete = true
					mu.Unlock()
				}
				if uri == "" {
					continue
				}
				if opts.SessionURI != "" && uri != opts.SessionURI && !strings.HasSuffix(uri, "/"+opts.SessionURI) {
					continue
				}
				perFileCap := maxPerSession
				if perFileCap <= 0 {
					perFileCap = limit
				}
				fileHits, fileIncomplete := scanFallbackFileEventsWithStatus(ctx, driver, uri, c.path, needle, perFileCap)
				if len(fileHits) == 0 && !fileIncomplete {
					continue
				}
				mu.Lock()
				if fileIncomplete {
					anyIncomplete = true
				}
				for _, h := range fileHits {
					if len(hits) >= limit {
						break
					}
					if maxPerSession > 0 && perSession[uri] >= maxPerSession {
						break
					}
					perSession[uri]++
					hits = append(hits, h)
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return hits, anyIncomplete
}

func deriveSessionFromFallbackPath(ctx context.Context, filePath string, roots []fallbackRoot) (driver, uri string, unreadable bool) {
	cleanPath := filepath.Clean(filePath)
	for _, r := range roots {
		cleanRoot := filepath.Clean(r.dir)
		if cleanPath == cleanRoot || strings.HasPrefix(cleanPath, cleanRoot+string(filepath.Separator)) {
			driver = r.driver
			break
		}
	}
	if driver == "" {
		return "", "", false
	}
	sid, hdrUnreadable := deriveCanonicalDiskSessionIDWithStatus(ctx, driver, filePath)
	if sid != "" {
		candidateURI := "lap://" + driver + "/" + sid
		if _, parsedID, ok := ParseExactSessionURI(candidateURI); !ok || parsedID != sid {
			return driver, "", true
		}
		return driver, candidateURI, hdrUnreadable
	}
	return driver, "", hdrUnreadable
}

func extractFallbackSnippet(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var obj map[string]any
	if json.Unmarshal([]byte(raw), &obj) == nil {
		for _, k := range []string{"content", "text", "message", "output"} {
			if s, ok := obj[k].(string); ok && strings.TrimSpace(s) != "" {
				return truncateSnippet(strings.Join(strings.Fields(s), " "), 260)
			}
		}
		if payload, ok := obj["payload"].(map[string]any); ok {
			for _, k := range []string{"text", "message", "content", "output"} {
				if s, ok := payload[k].(string); ok && strings.TrimSpace(s) != "" {
					return truncateSnippet(strings.Join(strings.Fields(s), " "), 260)
				}
			}
		}
	}
	return truncateSnippet(strings.Join(strings.Fields(raw), " "), 260)
}

// ResolveSingleSessionDirect locates a single session directly in native harness stores
// when state.db is cold/empty, upserts ONLY that one session, and indexes its transcript on demand.
func ResolveSingleSessionDirect(ctx context.Context, st *store.Store, selector string) (*store.Session, error) {
	var batch SessionReadBatch
	return batch.resolveSingleSessionDirect(ctx, st, selector)
}

func (b *SessionReadBatch) resolveSingleSessionDirect(ctx context.Context, st *store.Store, selector string) (*store.Session, error) {
	sel := strings.TrimSpace(selector)
	if sel == "" {
		return nil, sql.ErrNoRows
	}
	var driverHint, idPart string
	if strings.HasPrefix(sel, "lap://") {
		trimmed := strings.TrimPrefix(sel, "lap://")
		if d, id, ok := strings.Cut(trimmed, "/"); ok {
			driverHint = strings.ToLower(strings.TrimSpace(d))
			idPart = strings.TrimSpace(id)
		}
	} else {
		idPart = sel
	}
	if len(idPart) < 4 {
		return nil, sql.ErrNoRows
	}

	candidates, ok := b.candidates[driverHint]
	if !ok {
		var err error
		candidates, _, _, err = FastDiscoverRecentSessions(ctx, store.SessionFilter{
			IncludeAll:       true,
			IncludeSubagents: true,
			Driver:           driverHint,
			Limit:            400,
		})
		if err != nil {
			return nil, err
		}

		if b.candidates == nil {
			b.candidates = make(map[string][]store.Session)
		}
		b.candidates[driverHint] = candidates
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var matched []store.Session
	for _, s := range candidates {
		if s.SessionURI == sel {
			matched = []store.Session{s}
			break
		}
		idx := strings.LastIndex(s.SessionURI, "/")
		sid := s.SessionURI
		if idx >= 0 && idx+1 < len(s.SessionURI) {
			sid = s.SessionURI[idx+1:]
		}
		if sid == idPart || strings.HasPrefix(sid, idPart) || strings.HasSuffix(sid, idPart) {
			matched = append(matched, s)
			continue
		}
		if strings.HasPrefix(idPart, "local_") && strings.Contains(s.CapabilitiesJSON, `"`+idPart+`"`) {
			matched = append(matched, s)
		}
	}
	if len(matched) == 0 {
		return nil, sql.ErrNoRows
	}
	if len(matched) > 1 {
		uris := make([]string, 0, min(5, len(matched)))
		for i := 0; i < len(matched) && i < 5; i++ {
			uris = append(uris, matched[i].SessionURI)
		}
		return nil, &store.AmbiguousSessionError{Selector: sel, Candidates: uris}
	}

	sess := matched[0]
	if st != nil {
		if err := st.UpsertSession(ctx, &sess); err != nil {
			return nil, err
		}
		if err := b.ensureSessionIndexed(ctx, st, &sess); err != nil {
			return nil, err
		}
		if fresh, err := st.GetSession(ctx, sess.SessionURI); err == nil && fresh != nil {
			return fresh, nil
		}
	}
	return &sess, nil
}
