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

func extractAntigravityConvID(uriOrID string) string {
	s := strings.TrimSpace(uriOrID)
	s = strings.TrimPrefix(s, "lap://antigravity/")
	s = strings.TrimPrefix(s, "lap://agy/")
	return strings.TrimSpace(s)
}

func antigravityTranscriptPath(root AntigravityRoot, convID string) string {
	return filepath.Join(root.Dir, "brain", convID, ".system_generated", "logs", "transcript.jsonl")
}

func antigravityTranscriptFileInfo(path string) (os.FileInfo, bool) {
	if strings.TrimSpace(path) == "" {
		return nil, false
	}
	fi, err := os.Stat(path)
	if err != nil || fi.IsDir() {
		return nil, false
	}
	return fi, true
}

// ResolveAntigravityTranscriptPath locates the authoritative transcript.jsonl on disk
// across all local Antigravity roots (app, cli, ide). If multiple roots contain a
// transcript file, it prefers the newest ModTime (breaking ties in favor of cli).
func ResolveAntigravityTranscriptPath(uriOrID string) (path string, surface string) {
	convID := extractAntigravityConvID(uriOrID)
	if convID == "" {
		return "", ""
	}
	var bestPath, bestSurface string
	var bestMtime int64
	hasBest := false
	for _, root := range AntigravityRoots() {
		p := antigravityTranscriptPath(root, convID)
		fi, ok := antigravityTranscriptFileInfo(p)
		if !ok {
			continue
		}
		mtime := fi.ModTime().UnixNano()
		if !hasBest || mtime > bestMtime || (mtime == bestMtime && strings.EqualFold(root.Surface, "cli") && !strings.EqualFold(bestSurface, "cli")) {
			bestPath = p
			bestSurface = root.Surface
			bestMtime = mtime
			hasBest = true
		}
	}
	if !hasBest {
		return "", ""
	}
	return bestPath, bestSurface
}

func isAntigravityCLISource(source string) bool {
	return strings.Contains(strings.ToUpper(strings.TrimSpace(source)), "CLI")
}

// antigravityCanonicalRootFor determines whether a row read from currentRoot is a
// shadow/mirror of a conversation owned by another Antigravity root (for example,
// Antigravity App mirroring a CLI trajectory with stale IDLE status and no local transcript).
func antigravityCanonicalRootFor(convID, source string, currentRoot AntigravityRoot) (bestRoot AntigravityRoot, transcriptPath string, isShadow bool) {
	currentPath := antigravityTranscriptPath(currentRoot, convID)
	_, hasCurrent := antigravityTranscriptFileInfo(currentPath)
	resolvedPath, resolvedSurface := ResolveAntigravityTranscriptPath(convID)

	findRoot := func(surface string) (AntigravityRoot, bool) {
		for _, r := range AntigravityRoots() {
			if strings.EqualFold(r.Surface, surface) {
				return r, true
			}
		}
		return AntigravityRoot{}, false
	}

	if strings.EqualFold(currentRoot.Surface, "app") && isAntigravityCLISource(source) {
		if resolvedPath != "" {
			if r, ok := findRoot(resolvedSurface); ok {
				return r, resolvedPath, true
			}
		}
		if cliRoot, ok := findRoot("cli"); ok {
			return cliRoot, antigravityTranscriptPath(cliRoot, convID), true
		}
		return currentRoot, currentPath, true
	}

	if !hasCurrent && resolvedPath != "" && !strings.EqualFold(resolvedSurface, currentRoot.Surface) {
		if r, ok := findRoot(resolvedSurface); ok {
			return r, resolvedPath, true
		}
	}

	return currentRoot, currentPath, false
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
			if err := st.UpsertSessionsBatchPassive(ctx, fallbackBatch); err != nil {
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

	cutoffMs := eagerRetentionCutoffMs(opts)
	for _, cand := range candidates {
		if ctx.Err() != nil {
			return
		}
		if cutoffMs > 0 && cand.mtime > 0 && cand.mtime < cutoffMs {
			continue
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
			reconcileActiveAntigravitySessions(ctx, st, root, dbPath, rep)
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
		source := sqliteAnyToString(rowMap["source"])
		_, transcriptPath, isShadow := antigravityCanonicalRootFor(convID, source, root)
		if isShadow {
			continue
		}
		sessionURI := "lap://antigravity/" + convID
		seenSessions[sessionURI] = struct{}{}

		cwd := extractAntigravityCwd(sqliteAnyToString(rowMap["workspace_uris"]))
		killed := sqliteAnyToBool(rowMap["killed"])
		notFullyIdle := sqliteAnyToBool(rowMap["not_fully_idle"])
		rawStatus := strings.ToUpper(strings.TrimSpace(sqliteAnyToString(rowMap["status"])))
		updatedAt := parseAntigravityTime(rowMap["last_modified_time"], time.Now().UnixMilli())

		parentID := sqliteAnyToString(rowMap["parent_conversation_id"])
		if parentID == "" {
			parentID = parentMap[convID]
		}

		status, ownership, lifecycleState, statusSource := resolveAntigravityLifecycle(root.Surface, rawStatus, killed, notFullyIdle, parentID != "", transcriptPath)
		surface := root.Surface

		fi, hasCandidateTranscript := antigravityTranscriptFileInfo(transcriptPath)
		if hasCandidateTranscript {
			if _, ok := seenTranscripts[transcriptPath]; !ok {
				seenTranscripts[transcriptPath] = struct{}{}
				*candidates = append(*candidates, antigravityTranscriptCandidate{
					path:       transcriptPath,
					sessionURI: sessionURI,
					mtime:      fi.ModTime().UnixNano(),
				})
			}
		} else if existing, getErr := st.GetSession(ctx, sessionURI); getErr == nil && existing != nil {
			existingCaps := parseCapsMap(existing.CapabilitiesJSON)
			existingPath := stringFromMap(existingCaps, "transcriptPath")
			if _, hasExisting := antigravityTranscriptFileInfo(existingPath); hasExisting {
				transcriptPath = existingPath
				if existingSurf := stringFromMap(existingCaps, "surface"); existingSurf != "" {
					surface = existingSurf
				}
				existingActive := existing.Status == "running" || existing.Status == "starting" || existing.Status == "idle"
				if existingActive && status == "stopped" {
					status = existing.Status
					ownership = existing.Ownership
					if ls := stringFromMap(existingCaps, "lifecycleState"); ls != "" {
						lifecycleState = ls
					}
					if ss := stringFromMap(existingCaps, "statusSource"); ss != "" {
						statusSource = ss
					}
				}
				// Also preserve active status when this observed native conversation is bound to a
				// live running managed PeerHost session (e.g. `agy -p` still executing a background task).
				if status == "stopped" && existing.Ownership == "managed" && (existing.Status == "running" || existing.Status == "starting") && (existing.PID <= 0 || store.IsPIDAlive(existing.PID)) {
					status = existing.Status
					lifecycleState = "running"
					statusSource = "managed_peer_active"
				}
			}
		}

		caps := map[string]any{
			"surface":        surface,
			"transcriptPath": transcriptPath,
			"lifecycleState": lifecycleState,
			"statusSource":   statusSource,
		}
		if v := sqliteAnyToString(rowMap["title"]); v != "" {
			caps["title"] = v
		}
		if v := sqliteAnyToString(rowMap["preview"]); v != "" {
			caps["preview"] = truncateSnippet(v, 512)
		}
		if source != "" {
			caps["source"] = source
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

func lookupAntigravityParent(ctx context.Context, db *sql.DB, convID string) string {
	if db == nil || strings.TrimSpace(convID) == "" {
		return ""
	}
	cols, err := sqliteTableColumns(ctx, db, "conversation_parents")
	if err != nil || !cols["conversation_id"] || !cols["parent_id"] {
		return ""
	}
	var pid string
	if err := db.QueryRowContext(ctx, "SELECT parent_id FROM conversation_parents WHERE conversation_id = ? LIMIT 1", convID).Scan(&pid); err != nil {
		return ""
	}
	return strings.TrimSpace(pid)
}

func lookupAntigravityRowMetaFromDB(ctx context.Context, db *sql.DB, colSet map[string]bool, convID string) (cwd string, status string, updatedAt int64, found bool) {
	if db == nil || !colSet["conversation_id"] || strings.TrimSpace(convID) == "" {
		return "", "", 0, false
	}
	desired := []string{"workspace_uris", "status", "killed", "not_fully_idle", "last_modified_time"}
	var selectCols []string
	for _, c := range desired {
		if colSet[c] {
			selectCols = append(selectCols, c)
		}
	}
	if len(selectCols) == 0 {
		return "", "", 0, false
	}
	q := "SELECT " + strings.Join(selectCols, ", ") + " FROM conversation_summaries WHERE conversation_id = ? LIMIT 1"
	rawVals := make([]any, len(selectCols))
	ptrs := make([]any, len(selectCols))
	for i := range rawVals {
		ptrs[i] = &rawVals[i]
	}
	if err := db.QueryRowContext(ctx, q, convID).Scan(ptrs...); err != nil {
		return "", "", 0, false
	}
	rowMap := make(map[string]any, len(selectCols))
	for i, c := range selectCols {
		rowMap[c] = rawVals[i]
	}
	cwd = extractAntigravityCwd(sqliteAnyToString(rowMap["workspace_uris"]))
	if v := rowMap["last_modified_time"]; v != nil && sqliteAnyToString(v) != "" {
		updatedAt = parseAntigravityTime(v, 0)
	}
	killed := sqliteAnyToBool(rowMap["killed"])
	notFullyIdle := sqliteAnyToBool(rowMap["not_fully_idle"])
	rawStatus := strings.ToUpper(strings.TrimSpace(sqliteAnyToString(rowMap["status"])))
	if killed || (!notFullyIdle && !strings.Contains(rawStatus, "RUNNING")) {
		status = "stopped"
	} else {
		status = "running"
	}
	return cwd, status, updatedAt, true
}

func lookupAntigravityRowInRoot(ctx context.Context, rootDir, convID string) (cwd string, status string, updatedAt int64, found bool) {
	if strings.TrimSpace(rootDir) == "" || strings.TrimSpace(convID) == "" {
		return "", "", 0, false
	}
	dbPath := filepath.Join(rootDir, "conversation_summaries.db")
	if _, err := os.Stat(dbPath); err != nil {
		return "", "", 0, false
	}
	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(1500)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return "", "", 0, false
	}
	defer db.Close()
	colSet, err := sqliteTableColumns(ctx, db, "conversation_summaries")
	if err != nil || !colSet["conversation_id"] {
		return "", "", 0, false
	}
	return lookupAntigravityRowMetaFromDB(ctx, db, colSet, convID)
}

func refreshAntigravityDirectChildren(ctx context.Context, st *store.Store, root AntigravityRoot, parentConvID string, rep *SyncReport) {
	if st == nil || strings.TrimSpace(root.Dir) == "" || strings.TrimSpace(parentConvID) == "" {
		return
	}
	dbPath := filepath.Join(root.Dir, "conversation_summaries.db")
	if _, err := os.Stat(dbPath); err != nil {
		return
	}
	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(1500)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return
	}
	defer db.Close()

	colSet, err := sqliteTableColumns(ctx, db, "conversation_summaries")
	if err != nil || !colSet["conversation_id"] {
		return
	}

	childIDs := make(map[string]struct{})
	if colSet["parent_conversation_id"] {
		if rows, qErr := db.QueryContext(ctx, "SELECT conversation_id FROM conversation_summaries WHERE parent_conversation_id = ?", parentConvID); qErr == nil {
			for rows.Next() {
				var cid string
				if rows.Scan(&cid) == nil && strings.TrimSpace(cid) != "" {
					childIDs[strings.TrimSpace(cid)] = struct{}{}
				}
			}
			_ = rows.Close()
		}
	}
	if pCols, pErr := sqliteTableColumns(ctx, db, "conversation_parents"); pErr == nil && pCols["conversation_id"] && pCols["parent_id"] {
		if rows, qErr := db.QueryContext(ctx, "SELECT conversation_id FROM conversation_parents WHERE parent_id = ?", parentConvID); qErr == nil {
			for rows.Next() {
				var cid string
				if rows.Scan(&cid) == nil && strings.TrimSpace(cid) != "" {
					childIDs[strings.TrimSpace(cid)] = struct{}{}
				}
			}
			_ = rows.Close()
		}
	}
	if len(childIDs) == 0 {
		return
	}

	parentURI := "lap://antigravity/" + parentConvID
	var batch []*store.Session
	for cid := range childIDs {
		if ctx.Err() != nil {
			break
		}
		rowState := queryAntigravityRowState(ctx, db, colSet, map[string]string{cid: parentConvID}, cid)
		if !rowState.found {
			continue
		}
		transcriptPath := antigravityTranscriptPath(root, cid)
		if _, ok := antigravityTranscriptFileInfo(transcriptPath); !ok {
			if resolved, _ := ResolveAntigravityTranscriptPath(cid); resolved != "" {
				transcriptPath = resolved
			}
		}
		status, ownership, lifecycleState, statusSource := resolveAntigravityLifecycle(
			root.Surface,
			rowState.rawStatus,
			rowState.killed,
			rowState.notFullyIdle,
			true,
			transcriptPath,
		)
		caps := map[string]any{
			"surface":        root.Surface,
			"transcriptPath": transcriptPath,
			"lifecycleState": lifecycleState,
			"statusSource":   statusSource,
			"isSubagent":     true,
			"parentUri":      parentURI,
		}
		capsJSON := marshalCapsMap(caps)
		updatedAt := rowState.updatedAt
		if updatedAt == 0 {
			updatedAt = time.Now().UnixMilli()
		}
		batch = append(batch, &store.Session{
			SessionURI:       "lap://antigravity/" + cid,
			Driver:           "antigravity",
			Ownership:        ownership,
			Status:           status,
			CapabilitiesJSON: capsJSON,
			UpdatedAt:        updatedAt,
		})
	}
	if len(batch) > 0 {
		if err := st.UpsertSessionsBatch(ctx, batch); err == nil && rep != nil {
			rep.SessionsUpserted += len(batch)
		}
	}
}

func syncAntigravityTranscriptFile(ctx context.Context, st *store.Store, filePath, sessionURI string, rep *SyncReport) {
	rep.SourcesScanned++
	convID := antigravityConvIDFromTranscriptPath(filePath)
	nativeURI := ""
	if convID != "" {
		nativeURI = "lap://antigravity/" + convID
	}
	sourceID := "antigravity:jsonl:" + filePath
	if sessionURI != "" && nativeURI != "" && sessionURI != nativeURI {
		sourceID = "antigravity:managed-jsonl:" + sessionURI + ":" + filePath
	}

	existingSrc, err := st.GetTranscriptSource(ctx, sourceID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("antigravity get source %s: %v", filePath, err))
		return
	}
	startOffset := parseOffsetCursor(existingSrc)

	lines, newOffset, mtimeMs, err := readJSONLLinesIncremental(ctx, filePath, startOffset)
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

// resolveAntigravityLifecycle derives authoritative lifecycle truth for Antigravity
// App/IDE/CLI sessions from conversation_summaries.db combined with the transcript.jsonl tail.
func resolveAntigravityLifecycle(surface, rawStatus string, killed, notFullyIdle, isSubagent bool, transcriptPath string) (status, ownership, lifecycleState, statusSource string) {
	ownership = "observed"
	if killed {
		return "stopped", "observed", "terminal", "antigravity_db_killed"
	}
	isReportedActive := notFullyIdle || strings.Contains(strings.ToUpper(rawStatus), "RUNNING")
	if !isReportedActive {
		return "stopped", "observed", "terminal", "antigravity_db_idle"
	}
	if strings.EqualFold(strings.TrimSpace(surface), "cli") {
		ownership = "attached"
	}

	lastType, lastStatus, hasToolCalls, _, ok := inspectAntigravityTranscriptTail(transcriptPath)
	if ok && lastType == "PLANNER_RESPONSE" && !hasToolCalls && (lastStatus == "DONE" || lastStatus == "") {
		if isSubagent {
			return "stopped", "observed", "terminal", "antigravity_transcript_tail"
		}
		return "idle", ownership, "idle", "antigravity_transcript_tail"
	}
	if ok && (lastType == "USER_INPUT" || (lastType == "PLANNER_RESPONSE" && hasToolCalls) || lastType == "GENERIC" || lastStatus == "RUNNING" || lastStatus == "PENDING") {
		return "running", ownership, "running", "antigravity_db+transcript_tail"
	}
	return "idle", ownership, "unknown", "antigravity_db_unverified"
}

// resolveAntigravityStatusAndOwnership is a compatibility wrapper around resolveAntigravityLifecycle.
func resolveAntigravityStatusAndOwnership(surface, rawStatus string, killed, notFullyIdle bool, _ int64, transcriptPath string, _ int64) (status, ownership string) {
	status, ownership, _, _ = resolveAntigravityLifecycle(surface, rawStatus, killed, notFullyIdle, false, transcriptPath)
	return status, ownership
}

type antigravityRowState struct {
	rawStatus    string
	source       string
	killed       bool
	notFullyIdle bool
	parentID     string
	updatedAt    int64
	found        bool
}

func queryAntigravityRowState(ctx context.Context, db *sql.DB, colSet map[string]bool, parentMap map[string]string, convID string) antigravityRowState {
	if !colSet["conversation_id"] || convID == "" {
		return antigravityRowState{}
	}
	desired := []string{"status", "source", "not_fully_idle", "killed", "parent_conversation_id", "last_modified_time"}
	var selectCols []string
	for _, c := range desired {
		if colSet[c] {
			selectCols = append(selectCols, c)
		}
	}
	if len(selectCols) == 0 {
		return antigravityRowState{}
	}
	q := "SELECT " + strings.Join(selectCols, ", ") + " FROM conversation_summaries WHERE conversation_id = ? LIMIT 1"
	rawVals := make([]any, len(selectCols))
	ptrs := make([]any, len(selectCols))
	for i := range rawVals {
		ptrs[i] = &rawVals[i]
	}
	if err := db.QueryRowContext(ctx, q, convID).Scan(ptrs...); err != nil {
		return antigravityRowState{}
	}
	rowMap := make(map[string]any, len(selectCols))
	for i, c := range selectCols {
		rowMap[c] = rawVals[i]
	}
	parentID := sqliteAnyToString(rowMap["parent_conversation_id"])
	if parentID == "" && parentMap != nil {
		parentID = parentMap[convID]
	}
	var updatedAt int64
	if v := rowMap["last_modified_time"]; v != nil && sqliteAnyToString(v) != "" {
		updatedAt = parseAntigravityTime(v, 0)
	}
	return antigravityRowState{
		rawStatus:    strings.ToUpper(strings.TrimSpace(sqliteAnyToString(rowMap["status"]))),
		source:       sqliteAnyToString(rowMap["source"]),
		killed:       sqliteAnyToBool(rowMap["killed"]),
		notFullyIdle: sqliteAnyToBool(rowMap["not_fully_idle"]),
		parentID:     parentID,
		updatedAt:    updatedAt,
		found:        true,
	}
}

func reconcileActiveAntigravitySessions(ctx context.Context, st *store.Store, root AntigravityRoot, dbPath string, rep *SyncReport) {
	activeRows, _, _, err := st.ListSessionsFiltered(ctx, store.SessionFilter{
		IncludeAll:       false,
		IncludeSubagents: true,
		Driver:           "antigravity",
	})
	if err != nil || len(activeRows) == 0 {
		return
	}

	type candidate struct {
		sess *store.Session
		caps map[string]any
	}
	var cands []candidate
	for i := range activeRows {
		row := &activeRows[i]
		if row.Ownership == "managed" || strings.TrimSpace(row.SocketPath) != "" {
			continue
		}
		if row.Status != "running" && row.Status != "starting" {
			continue
		}
		caps := parseCapsMap(row.CapabilitiesJSON)
		surf := stringFromMap(caps, "surface")
		if surf != "" && !strings.EqualFold(surf, root.Surface) {
			continue
		}
		cands = append(cands, candidate{sess: row, caps: caps})
	}
	if len(cands) == 0 {
		return
	}

	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(3000)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return
	}
	defer db.Close()

	colSet, err := sqliteTableColumns(ctx, db, "conversation_summaries")
	if err != nil || !colSet["conversation_id"] {
		return
	}
	parentMap := loadAntigravityParents(ctx, db)

	now := time.Now().UnixMilli()
	for _, cand := range cands {
		if ctx.Err() != nil {
			return
		}
		convID := extractAntigravityConvID(cand.sess.SessionURI)
		rowState := queryAntigravityRowState(ctx, db, colSet, parentMap, convID)
		if !rowState.found {
			continue
		}
		if _, _, isShadow := antigravityCanonicalRootFor(convID, rowState.source, root); isShadow {
			continue
		}

		isSubagent := rowState.parentID != ""
		if !isSubagent {
			if b, ok := cand.caps["isSubagent"].(bool); ok && b {
				isSubagent = true
			}
		}
		transcriptPath := stringFromMap(cand.caps, "transcriptPath")
		surface := root.Surface
		capsChanged := false
		if _, ok := antigravityTranscriptFileInfo(transcriptPath); !ok {
			if resolvedPath, resolvedSurface := ResolveAntigravityTranscriptPath(convID); resolvedPath != "" {
				if resolvedSurface != "" && !strings.EqualFold(resolvedSurface, root.Surface) {
					continue
				}
				transcriptPath = resolvedPath
				cand.caps["transcriptPath"] = resolvedPath
				if resolvedSurface != "" {
					surface = resolvedSurface
					cand.caps["surface"] = resolvedSurface
				}
				capsChanged = true
			} else if transcriptPath == "" {
				transcriptPath = antigravityTranscriptPath(root, convID)
			}
		}

		status, ownership, lifecycleState, statusSource := resolveAntigravityLifecycle(
			surface,
			rowState.rawStatus,
			rowState.killed,
			rowState.notFullyIdle,
			isSubagent,
			transcriptPath,
		)
		prevLifecycle := stringFromMap(cand.caps, "lifecycleState")
		prevSource := stringFromMap(cand.caps, "statusSource")
		if capsChanged || cand.sess.Status != status || cand.sess.Ownership != ownership || prevLifecycle != lifecycleState || prevSource != statusSource {
			cand.caps["lifecycleState"] = lifecycleState
			cand.caps["statusSource"] = statusSource
			if isSubagent {
				cand.caps["isSubagent"] = true
				if rowState.parentID != "" {
					cand.caps["parentUri"] = "lap://antigravity/" + rowState.parentID
				}
			}
			cand.sess.Status = status
			cand.sess.Ownership = ownership
			cand.sess.CapabilitiesJSON = marshalCapsMap(cand.caps)
			cand.sess.UpdatedAt = now
			if st.UpsertSession(ctx, cand.sess) == nil {
				rep.SessionsUpserted++
			}
		}
	}
}

func inspectAntigravityTranscriptTail(filePath string) (lastType, lastStatus string, hasToolCalls bool, mtimeMs int64, ok bool) {
	if strings.TrimSpace(filePath) == "" {
		return "", "", false, 0, false
	}
	f, err := os.Open(filePath)
	if err != nil {
		return "", "", false, 0, false
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || fi.IsDir() || fi.Size() == 0 {
		return "", "", false, 0, false
	}
	mtimeMs = fi.ModTime().UnixMilli()

	const tailBytes int64 = 65536
	start := int64(0)
	if fi.Size() > tailBytes {
		start = fi.Size() - tailBytes
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return "", "", false, mtimeMs, false
	}
	buf, err := io.ReadAll(f)
	if err != nil || len(buf) == 0 {
		return "", "", false, mtimeMs, false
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
		st := strings.ToUpper(strings.TrimSpace(stringFromMap(obj, "status")))
		tcs, _ := obj["tool_calls"].([]any)
		return t, st, len(tcs) > 0, mtimeMs, true
	}
	return "", "", false, mtimeMs, false
}

// SameCanonicalDir compares two directory paths after resolving symlinks and cleaning.
func SameCanonicalDir(a, b string) bool {
	a = strings.TrimSpace(a)
	b = strings.TrimSpace(b)
	if a == "" || b == "" {
		return false
	}
	norm := func(p string) string {
		if resolved, err := filepath.EvalSymlinks(p); err == nil && resolved != "" {
			return filepath.Clean(resolved)
		}
		if abs, err := filepath.Abs(p); err == nil && abs != "" {
			return filepath.Clean(abs)
		}
		return filepath.Clean(p)
	}
	return norm(a) == norm(b)
}

// InspectAntigravityTranscriptHeader inspects at most the first 64 KiB of an Antigravity
// transcript.jsonl to extract earliest timestamp, workspace cwd, and initial user request.
func InspectAntigravityTranscriptHeader(path string) (firstTsMs int64, cwd string, firstUser string) {
	if strings.TrimSpace(path) == "" {
		return 0, "", ""
	}
	f, err := os.Open(path)
	if err != nil {
		return 0, "", ""
	}
	defer f.Close()
	buf := make([]byte, 64*1024)
	n, _ := f.Read(buf)
	if n <= 0 {
		return 0, "", ""
	}
	for _, rawLine := range strings.Split(string(buf[:n]), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		var obj map[string]any
		if json.Unmarshal([]byte(line), &obj) != nil {
			continue
		}
		if firstTsMs == 0 {
			if tsStr, ok := obj["timestamp"].(string); ok && tsStr != "" {
				if t, pErr := time.Parse(time.RFC3339Nano, tsStr); pErr == nil {
					firstTsMs = t.UnixMilli()
				} else if t, pErr := time.Parse(time.RFC3339, tsStr); pErr == nil {
					firstTsMs = t.UnixMilli()
				}
			}
		}
		var text string
		for _, k := range []string{"content", "text", "message"} {
			if s, ok := obj[k].(string); ok && s != "" {
				text = s
				break
			}
		}
		if text == "" {
			continue
		}
		if cwd == "" {
			if idx := strings.Index(text, "Command Working Directory:"); idx >= 0 {
				rest := text[idx+len("Command Working Directory:"):]
				if nl := strings.IndexByte(rest, '\n'); nl >= 0 {
					rest = rest[:nl]
				}
				if d := strings.TrimSpace(rest); d != "" {
					cwd = d
				}
			}
		}
		if cwd == "" {
			if idx := strings.Index(text, "Active Workspaces:"); idx >= 0 {
				rest := text[idx+len("Active Workspaces:"):]
				for _, wl := range strings.Split(rest, "\n") {
					wl = strings.TrimSpace(wl)
					if strings.HasPrefix(wl, "- ") {
						if d := strings.TrimSpace(strings.TrimPrefix(wl, "- ")); d != "" {
							cwd = d
							break
						}
					}
				}
			}
		}
		if firstUser == "" {
			if sIdx := strings.Index(text, "<USER_REQUEST>"); sIdx >= 0 {
				rest := text[sIdx+len("<USER_REQUEST>"):]
				if eIdx := strings.Index(rest, "</USER_REQUEST>"); eIdx >= 0 {
					rest = rest[:eIdx]
				}
				if u := strings.TrimSpace(rest); u != "" {
					firstUser = u
				}
			} else if tStr, _ := obj["type"].(string); strings.EqualFold(tStr, "USER") || strings.EqualFold(tStr, "user") || strings.EqualFold(tStr, "USER_INPUT") {
				firstUser = strings.TrimSpace(text)
			}
		}
		if firstTsMs > 0 && cwd != "" && firstUser != "" {
			break
		}
	}
	return firstTsMs, cwd, firstUser
}

func antigravityPromptsCorrelate(managedPrompt, candidatePrompt string) bool {
	norm := func(s string) string {
		return strings.Join(strings.Fields(strings.ToLower(strings.TrimSpace(s))), " ")
	}
	m := norm(managedPrompt)
	c := norm(candidatePrompt)
	if m == "" || c == "" {
		return true
	}
	if strings.Contains(c, m) || strings.Contains(m, c) {
		return true
	}
	const prefixLen = 48
	mp, cp := m, c
	if len(mp) > prefixLen {
		mp = mp[:prefixLen]
	}
	if len(cp) > prefixLen {
		cp = cp[:prefixLen]
	}
	return strings.Contains(c, mp) || strings.Contains(m, cp)
}

// ReconcileManagedAntigravityBinding validates and non-disruptively self-heals the native CLI
// conversation binding on a managed Antigravity session without restarting the PeerHost process:
//  1. If a cached nativeConversationId / transcriptPath belongs to a different workspace cwd or
//     finished before this managed session launched, it scrubs the stale binding and purges ONLY
//     the misbound raw_file transcript_events/transcript_sources under sess.SessionURI.
//  2. If unbound, it discovers the unique CLI conversation matching launch time, workspace cwd,
//     and optional PeerHost prompt (fail-closed when ambiguous or lacking positive cwd match).
func ReconcileManagedAntigravityBinding(ctx context.Context, st *store.Store, sess *store.Session) bool {
	if st == nil || sess == nil {
		return false
	}
	drv := strings.ToLower(strings.TrimSpace(sess.Driver))
	if drv != "antigravity" && drv != "agy" {
		return false
	}
	if sess.Ownership != "managed" && strings.TrimSpace(sess.SocketPath) == "" {
		return false
	}

	var cliRoot string
	for _, r := range AntigravityRoots() {
		if strings.EqualFold(r.Surface, "cli") {
			cliRoot = r.Dir
			break
		}
	}

	var launchMs int64
	if sess.ProcStartMs > 0 {
		launchMs = sess.ProcStartMs
	}
	if evs, eErr := st.ListLifecycleEvents(ctx, sess.SessionURI, 0, 50); eErr == nil {
		for _, ev := range evs {
			if ev.Kind == "turn_started" && ev.CreatedAt > 0 {
				if launchMs == 0 || ev.CreatedAt < launchMs {
					launchMs = ev.CreatedAt
				}
				break
			}
		}
	}
	var minStartMs int64
	if launchMs > 0 {
		minStartMs = launchMs - 2000
	}

	caps := parseCapsMap(sess.CapabilitiesJSON)
	cachedConvID := stringFromMap(caps, "nativeConversationId")
	if cachedConvID == "" {
		if nURI := stringFromMap(caps, "nativeSessionUri"); nURI != "" {
			cachedConvID = extractAntigravityConvID(nURI)
		}
	}
	cachedPath := stringFromMap(caps, "transcriptPath")
	if cachedConvID == "" && cachedPath != "" {
		normPath := strings.ReplaceAll(cachedPath, "\\", "/")
		if idx := strings.Index(normPath, "/brain/"); idx >= 0 {
			rest := normPath[idx+len("/brain/"):]
			if slash := strings.IndexByte(rest, '/'); slash > 0 {
				cachedConvID = rest[:slash]
			}
		}
	}

	changed := false
	var scrubbedConvID string
	if cachedConvID != "" {
		checkPath := cachedPath
		if checkPath == "" {
			checkPath, _ = ResolveAntigravityTranscriptPath(cachedConvID)
		}
		var checkFI os.FileInfo
		var hasCheckFI bool
		if checkPath != "" {
			if fi, ok := antigravityTranscriptFileInfo(checkPath); ok {
				checkFI = fi
				hasCheckFI = true
			}
		}

		var nativeCwd string
		var nativeModMs int64
		if nr, gErr := st.GetSession(ctx, "lap://antigravity/"+cachedConvID); gErr == nil && nr != nil && nr.Ownership != "managed" && strings.TrimSpace(nr.SocketPath) == "" {
			nativeCwd = strings.TrimSpace(nr.Cwd)
			nativeModMs = nr.UpdatedAt
		}
		if cliRoot != "" && (nativeCwd == "" || nativeModMs == 0) {
			if dbCwd, _, dbUpdatedAt, found := lookupAntigravityRowInRoot(ctx, cliRoot, cachedConvID); found {
				if nativeCwd == "" {
					nativeCwd = strings.TrimSpace(dbCwd)
				}
				if nativeModMs == 0 {
					nativeModMs = dbUpdatedAt
				}
			}
		}
		firstTsMs, hdrCwd, _ := InspectAntigravityTranscriptHeader(checkPath)
		if nativeCwd == "" {
			nativeCwd = hdrCwd
		}
		if hasCheckFI {
			if fiMod := checkFI.ModTime().UnixMilli(); fiMod > nativeModMs {
				nativeModMs = fiMod
			}
		}

		cwdMismatch := strings.TrimSpace(sess.Cwd) != "" && nativeCwd != "" && !SameCanonicalDir(nativeCwd, sess.Cwd)
		preSpawnMod := minStartMs > 0 && nativeModMs > 0 && nativeModMs < minStartMs
		preSpawnFirst := minStartMs > 0 && firstTsMs > 0 && firstTsMs < minStartMs
		if cwdMismatch || preSpawnMod || preSpawnFirst {
			scrubbedConvID = cachedConvID
			_ = st.PurgeSessionTranscriptEventsByRawSubstr(ctx, sess.SessionURI, "/brain/"+cachedConvID+"/")
			if cachedPath != "" {
				_ = st.PurgeSessionTranscriptEventsByRawSubstr(ctx, sess.SessionURI, cachedPath)
			}
			delete(caps, "nativeConversationId")
			delete(caps, "nativeSessionUri")
			delete(caps, "transcriptPath")
			sess.CapabilitiesJSON = marshalCapsMap(caps)
			sess.UpdatedAt = time.Now().UnixMilli()
			_ = st.UpsertSession(ctx, sess)
			cachedConvID = ""
			cachedPath = ""
			changed = true
		} else if sess.Status == "crashed" && hasCheckFI {
			// If a crashed managed PeerHost's bound native CLI conversation was resumed externally
			// (e.g. `agy --conversation <id>`), its transcript mtime advances past sess.UpdatedAt.
			// Heal the stale crashed status and clear the dead SocketPath so summary/probe reflect reality.
			modMs := checkFI.ModTime().UnixMilli()
			if modMs > sess.UpdatedAt {
				if sess.SocketPath != "" {
					_ = os.Remove(sess.SocketPath)
					sess.SocketPath = ""
				}
				sess.PID = 0
				lastType, lastStatus, hasToolCalls, _, tailOK := inspectAntigravityTranscriptTail(checkPath)
				if tailOK && (lastType == "USER_INPUT" || (lastType == "PLANNER_RESPONSE" && hasToolCalls) || lastType == "GENERIC" || lastStatus == "RUNNING" || lastStatus == "PENDING") {
					sess.Status = "running"
				} else {
					sess.Status = "idle"
				}
				sess.UpdatedAt = modMs
				_ = st.UpsertSession(ctx, sess)
				changed = true
			}
		}

		if cachedConvID != "" {
			return changed
		}
	}

	if cliRoot == "" {
		return changed
	}

	// Slow path (unbound or just scrubbed): load ONLY Antigravity sessions to avoid scanning
	// tens of thousands of unrelated driver rows in state.db.
	boundElsewhere := map[string]struct{}{}
	nativeRows := map[string]store.Session{}
	if agySessions, lErr := st.ListSessionsByDrivers(ctx, "antigravity", "agy"); lErr == nil {
		for _, other := range agySessions {
			if other.SessionURI != sess.SessionURI {
				oCaps := parseCapsMap(other.CapabilitiesJSON)
				if nid := stringFromMap(oCaps, "nativeConversationId"); nid != "" {
					boundElsewhere[nid] = struct{}{}
				}
			}
			if other.Ownership != "managed" && strings.TrimSpace(other.SocketPath) == "" {
				cid := extractAntigravityConvID(other.SessionURI)
				if cid != "" && !strings.HasPrefix(cid, "sess-") {
					nativeRows[cid] = other
				}
			}
		}
	}

	// Discover the true native CLI conversation (fail-closed on cwd + launch time + optional PeerHost prompt).
	var managedFirstUser string
	if tev, tErr := st.ListTranscriptEvents(ctx, sess.SessionURI); tErr == nil {
		for _, e := range tev {
			if e.Role == "user" && strings.TrimSpace(e.RawFile) == "" && strings.TrimSpace(e.TextSnippet) != "" {
				managedFirstUser = strings.TrimSpace(e.TextSnippet)
				break
			}
		}
	}

	brainDir := filepath.Join(cliRoot, "brain")
	entries, err := os.ReadDir(brainDir)
	if err != nil {
		return changed
	}

	// Lazily open antigravity-cli/conversation_summaries.db once for candidate metadata lookups.
	var cliDB *sql.DB
	var cliCols map[string]bool
	cliDBTried := false
	defer func() {
		if cliDB != nil {
			_ = cliDB.Close()
		}
	}()
	lookupCLICandMeta := func(convID string) (string, string, int64, bool) {
		if !cliDBTried {
			cliDBTried = true
			dbPath := filepath.Join(cliRoot, "conversation_summaries.db")
			if _, sErr := os.Stat(dbPath); sErr == nil {
				dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(1500)", dbPath)
				if db, oErr := sql.Open("sqlite", dsn); oErr == nil {
					if cols, cErr := sqliteTableColumns(ctx, db, "conversation_summaries"); cErr == nil && cols["conversation_id"] {
						cliDB = db
						cliCols = cols
					} else {
						_ = db.Close()
					}
				}
			}
		}
		if cliDB == nil {
			return "", "", 0, false
		}
		return lookupAntigravityRowMetaFromDB(ctx, cliDB, cliCols, convID)
	}

	type cand struct {
		convID string
		path   string
	}
	var cands []cand
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		convID := entry.Name()
		if convID == scrubbedConvID {
			continue
		}
		if _, taken := boundElsewhere[convID]; taken {
			continue
		}
		tp := filepath.Join(brainDir, convID, ".system_generated", "logs", "transcript.jsonl")
		fi, sErr := os.Stat(tp)
		if sErr != nil || fi.IsDir() || fi.Size() == 0 {
			continue
		}
		mtimeMs := fi.ModTime().UnixMilli()
		if minStartMs > 0 && mtimeMs < minStartMs {
			continue
		}
		firstTsMs, hdrCwd, hdrUser := InspectAntigravityTranscriptHeader(tp)
		if firstTsMs > 0 && minStartMs > 0 && firstTsMs < minStartMs {
			continue
		}
		candCwd := hdrCwd
		if nr, ok := nativeRows[convID]; ok {
			if candCwd == "" {
				candCwd = strings.TrimSpace(nr.Cwd)
			}
			if nr.Status == "stopped" && minStartMs > 0 && nr.UpdatedAt > 0 && nr.UpdatedAt < minStartMs {
				continue
			}
		} else if dbCwd, dbStatus, dbUpdatedAt, found := lookupCLICandMeta(convID); found {
			if candCwd == "" {
				candCwd = strings.TrimSpace(dbCwd)
			}
			if dbStatus == "stopped" && minStartMs > 0 && dbUpdatedAt > 0 && dbUpdatedAt < minStartMs {
				continue
			}
		}
		if strings.TrimSpace(sess.Cwd) != "" {
			if candCwd == "" || !SameCanonicalDir(candCwd, sess.Cwd) {
				continue
			}
		}
		if managedFirstUser != "" && hdrUser != "" && !antigravityPromptsCorrelate(managedFirstUser, hdrUser) {
			continue
		}
		cands = append(cands, cand{convID: convID, path: tp})
	}
	if len(cands) == 1 {
		caps["nativeConversationId"] = cands[0].convID
		caps["nativeSessionUri"] = "lap://antigravity/" + cands[0].convID
		caps["transcriptPath"] = cands[0].path
		caps["surface"] = "cli"
		sess.CapabilitiesJSON = marshalCapsMap(caps)
		sess.UpdatedAt = time.Now().UnixMilli()
		_ = st.UpsertSession(ctx, sess)
		return true
	}
	return changed
}
