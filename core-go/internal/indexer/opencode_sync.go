package indexer

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func syncOpenCode(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	dataDir := OpenCodeDataDir()
	if dataDir == "" {
		return
	}
	if _, err := os.Stat(dataDir); err != nil {
		return
	}

	syncOpenCodeSQLite(ctx, st, filepath.Join(dataDir, "opencode.db"), opts, rep)
	syncOpenCodeStorageJSON(ctx, st, filepath.Join(dataDir, "storage", "session"), opts, rep)
}

func syncOpenCodeSQLite(ctx context.Context, st *store.Store, dbPath string, opts SyncOptions, rep *SyncReport) {
	if _, err := os.Stat(dbPath); err != nil {
		return
	}
	const sigSourceID = "opencode:sqlite:sessions:sig"
	sig := sqliteDBSignature(dbPath)
	if !opts.FullScan {
		if prev, err := st.GetTranscriptSource(ctx, sigSourceID); err == nil && prev != nil && prev.CursorToken == sig && prev.Locator == dbPath {
			return
		}
	}
	rep.SourcesScanned++

	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(3000)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("opencode sqlite open %s: %v", dbPath, err))
		return
	}
	defer db.Close()

	colSet, err := sqliteTableColumns(ctx, db, "session_v2")
	if err != nil || len(colSet) == 0 || !colSet["id"] {
		return
	}

	desiredCols := []string{"id", "parent_id", "directory", "title", "model", "time_updated", "time_created", "time_archived"}
	var selectCols []string
	for _, c := range desiredCols {
		if colSet[c] {
			selectCols = append(selectCols, c)
		}
	}

	rows, err := db.QueryContext(ctx, "SELECT "+strings.Join(selectCols, ", ")+" FROM session_v2")
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("opencode sqlite query session_v2: %v", err))
		return
	}
	defer rows.Close()

	var batch []*store.Session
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
		updatedAt := sqliteAnyToInt64(rowMap["time_updated"])
		if updatedAt == 0 {
			updatedAt = sqliteAnyToInt64(rowMap["time_created"])
		}
		if updatedAt > 0 {
			updatedAt = normalizeEpochMs(updatedAt)
		} else {
			updatedAt = time.Now().UnixMilli()
		}

		caps := map[string]any{}
		if v := sqliteAnyToString(rowMap["title"]); v != "" {
			caps["title"] = v
		}
		if v := sqliteAnyToString(rowMap["model"]); v != "" {
			caps["model"] = v
		}
		if v := sqliteAnyToString(rowMap["parent_id"]); v != "" {
			caps["isSubagent"] = true
			caps["parentSessionUri"] = "lap://opencode/" + v
		}
		if sqliteAnyToInt64(rowMap["time_archived"]) > 0 {
			caps["archived"] = true
		}
		capsJSON := "{}"
		if len(caps) > 0 {
			if b, err := json.Marshal(caps); err == nil {
				capsJSON = string(b)
			}
		}

		batch = append(batch, &store.Session{
			SessionURI:       "lap://opencode/" + id,
			Driver:           "opencode",
			Ownership:        "observed",
			Cwd:              sqliteAnyToString(rowMap["directory"]),
			Status:           "stopped",
			CapabilitiesJSON: capsJSON,
			UpdatedAt:        updatedAt,
		})
	}
	if len(batch) > 0 {
		if err := st.UpsertSessionsBatchPassive(ctx, batch); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("opencode sqlite batch upsert: %v", err))
		} else {
			rep.SessionsUpserted += len(batch)
		}
	}

	// Always save SQLite signature watermark after scanning session_v2.
	defer func() {
		_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID:    sigSourceID,
			Driver:      "opencode",
			SessionURI:  "lap://opencode/_sqlite_sig",
			SourceKind:  "sqlite_sig",
			Locator:     dbPath,
			CursorToken: sig,
			MtimeMs:     time.Now().UnixMilli(),
		})
	}()

	// Incrementally index session_message rows using max time_created watermark.
	msgCols, err := sqliteTableColumns(ctx, db, "session_message")
	if err != nil || !msgCols["session_id"] || !msgCols["data"] {
		return
	}
	watermark := int64(0)
	if src, err := st.GetTranscriptSource(ctx, "opencode:sqlite:messages"); err == nil && src != nil {
		watermark = src.MtimeMs
	}

	mRows, err := db.QueryContext(ctx, "SELECT id, session_id, type, seq, time_created, data FROM session_message WHERE time_created > ? ORDER BY time_created ASC, seq ASC", watermark)
	if err != nil {
		return
	}
	defer mRows.Close()

	maxTS := watermark
	bySession := map[string][]*store.TranscriptEvent{}
	for mRows.Next() {
		if ctx.Err() != nil {
			return
		}
		var id, sid, msgType, data string
		var seq int
		var ts int64
		if err := mRows.Scan(&id, &sid, &msgType, &seq, &ts, &data); err != nil {
			continue
		}
		if ts > maxTS {
			maxTS = ts
		}
		text := extractOpenCodeMessageText(data)
		if text == "" {
			continue
		}
		role := normalizeRole(msgType, "assistant")
		bySession["lap://opencode/"+sid] = append(bySession["lap://opencode/"+sid], &store.TranscriptEvent{
			SessionURI:  "lap://opencode/" + sid,
			TurnID:      id,
			Role:        role,
			Kind:        "message",
			TextSnippet: truncateSnippet(text, maxSnippetBytes),
			RawFile:     dbPath,
			CreatedAt:   normalizeEpochMs(ts),
		})
	}

	for uri, evs := range bySession {
		nextSeq, err := st.NextTranscriptSeq(ctx, uri)
		if err != nil {
			continue
		}
		for _, ev := range evs {
			ev.Seq = nextSeq
			nextSeq++
		}
		if err := st.InsertTranscriptEventsBatch(ctx, evs); err == nil {
			rep.EventsIndexed += len(evs)
		}
	}
	if maxTS > watermark {
		_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID:    "opencode:sqlite:messages",
			Driver:      "opencode",
			SessionURI:  "lap://opencode/_messages",
			SourceKind:  "sqlite",
			Locator:     dbPath,
			CursorToken: strconv.FormatInt(maxTS, 10),
			MtimeMs:     maxTS,
		})
	}
}

func extractOpenCodeMessageText(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		return raw
	}
	if t := stringFromMap(obj, "text", "content", "message", "summary"); t != "" {
		return t
	}
	if parts, ok := obj["parts"].([]any); ok {
		var out []string
		for _, p := range parts {
			if m, ok := p.(map[string]any); ok {
				if t := stringFromMap(m, "text", "content"); t != "" {
					out = append(out, t)
				}
			}
		}
		if len(out) > 0 {
			return strings.Join(out, "\n")
		}
	}
	return ""
}

func syncOpenCodeStorageJSON(ctx context.Context, st *store.Store, root string, opts SyncOptions, rep *SyncReport) {
	const wmID = "opencode:storage:watermark"
	var watermark int64
	if !opts.FullScan {
		if src, err := st.GetTranscriptSource(ctx, wmID); err == nil && src != nil {
			watermark = src.MtimeMs
		}
	}
	files := walkFilesWithMtimePruned(root, ".json", nil, watermark)
	if len(files) == 0 {
		return
	}
	var changed []fileWithMtime
	maxMtime := watermark
	for _, f := range files {
		if f.mtimeMs > maxMtime {
			maxMtime = f.mtimeMs
		}
		if opts.FullScan || f.mtimeMs > watermark {
			changed = append(changed, f)
		}
	}
	if len(changed) == 0 {
		return
	}
	rep.SourcesScanned += len(changed)

	var batch []*store.Session
	for _, f := range changed {
		if ctx.Err() != nil {
			return
		}
		data, err := os.ReadFile(f.path)
		if err != nil {
			continue
		}
		var doc struct {
			ID        string `json:"id"`
			ParentID  string `json:"parentID"`
			Directory string `json:"directory"`
			Title     string `json:"title"`
			Time      struct {
				Created int64 `json:"created"`
				Updated int64 `json:"updated"`
			} `json:"time"`
		}
		if json.Unmarshal(data, &doc) != nil || doc.ID == "" {
			continue
		}
		updatedAt := doc.Time.Updated
		if updatedAt == 0 {
			updatedAt = doc.Time.Created
		}
		if updatedAt > 0 {
			updatedAt = normalizeEpochMs(updatedAt)
		} else {
			updatedAt = f.mtimeMs
		}
		caps := map[string]any{}
		if doc.Title != "" {
			caps["title"] = doc.Title
		}
		if doc.ParentID != "" {
			caps["isSubagent"] = true
			caps["parentSessionUri"] = "lap://opencode/" + doc.ParentID
		}
		capsJSON := "{}"
		if len(caps) > 0 {
			if b, err := json.Marshal(caps); err == nil {
				capsJSON = string(b)
			}
		}
		batch = append(batch, &store.Session{
			SessionURI:       "lap://opencode/" + doc.ID,
			Driver:           "opencode",
			Ownership:        "observed",
			Cwd:              doc.Directory,
			Status:           "stopped",
			CapabilitiesJSON: capsJSON,
			UpdatedAt:        updatedAt,
		})
	}
	if len(batch) > 0 {
		if err := st.UpsertSessionsBatchPassive(ctx, batch); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("opencode json batch upsert: %v", err))
		} else {
			rep.SessionsUpserted += len(batch)
		}
	}
	if maxMtime > watermark {
		_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID:    wmID,
			Driver:      "opencode",
			SessionURI:  "lap://opencode/_storage_watermark",
			SourceKind:  "watermark",
			Locator:     root,
			CursorToken: strconv.FormatInt(maxMtime, 10),
			MtimeMs:     maxMtime,
		})
	}
}
