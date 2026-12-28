package reader_test

import (
	"context"
	"database/sql"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pressly/goose/v3"
	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/pkg/reader"
	"github.com/OffloopHQ/local-agent-protocol/spec"
)

func isolateReaderEnv(t *testing.T) (tmp, dbPath, codexHome, claudeHome, agyHome string) {
	t.Helper()
	tmp = t.TempDir()
	dbPath = filepath.Join(tmp, "lap", "state.db")
	codexHome = filepath.Join(tmp, "codex")
	claudeHome = filepath.Join(tmp, "claude")
	agyHome = filepath.Join(tmp, "gemini")
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("CLAUDE_CONFIG_DIR", "")
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-app"))
	t.Setenv("LAP_GEMINI_HOME", agyHome)
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyHome)
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_GROKBOT_HOME", filepath.Join(tmp, "grok"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", filepath.Join(tmp, "grok-as"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("LAP_TRANSCRIPT_RETENTION_DAYS", "")
	return
}

func TestReader_FullHydrationAbove4096WhitespaceBoundariesAndMultiToolCall(t *testing.T) {
	_, dbPath, codexHome, _, agyHome := isolateReaderEnv(t)
	nowISO := time.Now().UTC().Format(time.RFC3339)

	// Cover exact 4096-byte truncation boundaries:
	// 1. 8000-byte normal text
	// 2. Single space at byte 4096 (Round 2 P1-5 exact reproducer!)
	// 3. Consecutive spaces + newline straddling byte 4096
	// 4. Multi-byte UTF-8 CJK straddling byte 4096
	longMsg1 := "START_8K_" + strings.Repeat("A", 7980) + "_END_8K"
	spaceBoundary := strings.Repeat("A", 4095) + " " + "SPACE_END"
	multiSpaceBoundary := strings.Repeat("B", 4090) + "   \n  " + "MULTISPACE_END"
	utf8Boundary := strings.Repeat("C", 4094) + "中文字界_UTF8_END"

	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "22")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	codexFile := filepath.Join(codexDir, "rollout-2026-12-22T10-00-00-long-codex-1.jsonl")
	codexLines := strings.Join([]string{
		fmt.Sprintf(`{"timestamp":%q,"type":"session_meta","payload":{"id":"long-codex-1","cwd":"/repo/demo"}}`, nowISO),
		fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":%q}]}}`, nowISO, longMsg1),
		fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":%q}]}}`, nowISO, spaceBoundary),
		fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":%q}]}}`, nowISO, multiSpaceBoundary),
		fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":%q}]}}`, nowISO, utf8Boundary),
	}, "\n") + "\n"
	if err := os.WriteFile(codexFile, []byte(codexLines), 0o644); err != nil {
		t.Fatal(err)
	}

	agyDir := filepath.Join(agyHome, "antigravity-cli", "brain", "long-agy-1", ".system_generated", "logs")
	if err := os.MkdirAll(agyDir, 0o755); err != nil {
		t.Fatal(err)
	}
	shared := strings.Repeat("B", 4200)
	agyRec := map[string]any{
		"type":       "PLANNER_RESPONSE",
		"step_index": 1,
		"created_at": nowISO,
		"content":    "two large edits",
		"tool_calls": []any{
			map[string]any{"name": "edit_file", "args": map[string]any{"path": "/a.go", "content": shared + "_TAIL_ONE"}},
			map[string]any{"name": "edit_file", "args": map[string]any{"path": "/a.go", "content": shared + "_TAIL_TWO"}},
		},
	}
	b, _ := json.Marshal(agyRec)
	if err := os.WriteFile(filepath.Join(agyDir, "transcript.jsonl"), append(b, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	rdr := reader.New(reader.Config{DBPath: dbPath})

	if _, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "START_8K", Providers: []string{"codex"}}); err != nil {
		t.Fatalf("Search error: %v", err)
	}

	// Sequential pagination via NextSeq across all 4 boundary messages.
	expected := []string{longMsg1, spaceBoundary, multiSpaceBoundary, utf8Boundary}
	fromSeq := 1
	for i, want := range expected {
		resp, err := rdr.Read(ctx, reader.ReadRequest{
			V:          1,
			SessionURI: "lap://codex/long-codex-1",
			FromSeq:    fromSeq,
			Limit:      1,
			MaxChars:   16_000,
		})
		if err != nil {
			t.Fatalf("Read seq=%d failed: %v", fromSeq, err)
		}
		if len(resp.Events) != 1 || resp.Events[0].Text != want || resp.Events[0].Truncated || resp.Partial {
			t.Fatalf("seq=%d hydration mismatch: gotLen=%d wantLen=%d truncated=%v partial=%v", fromSeq, len(resp.Events[0].Text), len(want), resp.Events[0].Truncated, resp.Partial)
		}
		if i < len(expected)-1 {
			if resp.NextSeq == nil || *resp.NextSeq != fromSeq+1 {
				t.Fatalf("expected NextSeq=%d, got %v", fromSeq+1, resp.NextSeq)
			}
			fromSeq = *resp.NextSeq
		} else if resp.NextSeq != nil {
			t.Fatalf("expected nil NextSeq on last event, got %d", *resp.NextSeq)
		}
	}

	// Antigravity multi-event >4200B edit_file exact hydration on isolated page.
	if _, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "two large edits", Providers: []string{"antigravity"}}); err != nil {
		t.Fatalf("Search antigravity error: %v", err)
	}
	p3, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://antigravity/long-agy-1", FromSeq: 3, Limit: 1, MaxChars: 16_000})
	if err != nil || len(p3.Events) != 1 || !strings.Contains(p3.Events[0].Text, "_TAIL_TWO") || strings.Contains(p3.Events[0].Text, "_TAIL_ONE") {
		t.Fatalf("expected exact second >4200B edit_file call, got resp=%+v err=%v", p3, err)
	}

	// Deleting raw file fails Read with ErrSourceChanged.
	if err := os.Remove(codexFile); err != nil {
		t.Fatal(err)
	}
	_, err = rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://codex/long-codex-1", FromSeq: 1, Limit: 1})
	var rErr *reader.Error
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrSourceChanged {
		t.Fatalf("expected ErrSourceChanged after deleting raw file, got %v", err)
	}
}

func TestReader_FTSErrorsGeminiTruncationAndFilesMentionedOnly(t *testing.T) {
	tmp, dbPath, _, _, _ := isolateReaderEnv(t)
	ctx := context.Background()

	// Real Gemini chat JSON file on disk (no nonexistent fake.json!).
	geminiTrunc := "geminiNeedle " + strings.Repeat("G", 4075) + "        "
	if len(geminiTrunc) != 4096 {
		t.Fatalf("expected 4096-byte raw gemini snippet, got %d", len(geminiTrunc))
	}
	geminiFile := filepath.Join(tmp, "gemini-chat.json")
	geminiFull := geminiTrunc + "MORE_TAIL"
	geminiBody, _ := json.Marshal(map[string]any{"sessionId": "gem-1", "messages": []any{map[string]any{"role": "assistant", "content": geminiFull}}})
	if err := os.WriteFile(geminiFile, geminiBody, 0o644); err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       "lap://gemini-cli/gem-1",
		Driver:           "gemini-cli",
		Ownership:        "observed",
		Status:           "stopped",
		CapabilitiesJSON: `{"title":"Gemini Session"}`,
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.InsertTranscriptEventsBatch(ctx, []*store.TranscriptEvent{
		{
			SessionURI:   "lap://gemini-cli/gem-1",
			Seq:          1,
			Role:         "assistant",
			Kind:         "message",
			ToolName:     "edit_file",
			FilesTouched: `["/repo/main.go"]`,
			TextSnippet:  geminiTrunc,
			RawFile:      geminiFile,
			RawOffset:    0,
			RawLen:       int64(len(geminiBody)),
			CreatedAt:    time.Now().UnixMilli(),
		},
	}); err != nil {
		t.Fatal(err)
	}
	st.Close()

	rdr := reader.New(reader.Config{DBPath: dbPath})

	// P1-8: Unsearchable quote-only queries return ErrInvalidRequest.
	for _, badQ := range []string{`"`, `""`, `"""`} {
		_, err = rdr.Search(ctx, reader.SearchRequest{V: 1, Query: badQ})
		var rErr *reader.Error
		if !errors.As(err, &rErr) || rErr.Code != reader.ErrInvalidRequest {
			t.Fatalf("expected ErrInvalidRequest for %q, got %v", badQ, err)
		}
	}

	// P1-3 & P2-2: Gemini alias matches driver="gemini-cli", files_modified stays omitted without verified write proof.
	sResp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "geminiNeedle", Providers: []string{"gemini"}})
	if err != nil || len(sResp.Hits) != 1 || sResp.Hits[0].Provider != "gemini-cli" {
		t.Fatalf("expected 1 gemini-cli hit, got resp=%+v err=%v", sResp, err)
	}
	if len(sResp.Hits[0].FilesModified) != 0 {
		t.Fatalf("expected no unverified files_modified: %+v", sResp.Hits[0])
	}

	// Gemini now hydrates full untruncated text from its JSON chat file (even >4096B with trailing spaces at cut boundary!).
	gRead, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://gemini-cli/gem-1", FromSeq: 1, Limit: 1, MaxChars: 16_000})
	if err != nil || len(gRead.Events) != 1 || gRead.Events[0].Text != geminiFull || gRead.Events[0].Truncated {
		t.Fatalf("expected full hydrated Gemini text, got resp=%+v err=%v", gRead, err)
	}

	// Deleting the Gemini JSON file MUST filter Search hits and reject Read with ErrSourceChanged!
	if err := os.Remove(geminiFile); err != nil {
		t.Fatal(err)
	}
	gDelSearch, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "geminiNeedle", Providers: []string{"gemini-cli"}})
	if err != nil || len(gDelSearch.Hits) != 0 {
		t.Fatalf("expected 0 hits after deleting Gemini JSON file, got resp=%+v err=%v", gDelSearch, err)
	}
	_, err = rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://gemini-cli/gem-1", FromSeq: 1, Limit: 1})
	var delErr *reader.Error
	if !errors.As(err, &delErr) || delErr.Code != reader.ErrSourceChanged {
		t.Fatalf("expected ErrSourceChanged after deleting Gemini JSON file, got %v", err)
	}

	// P1-8 & P2-3: Actual SQLite FTS execution failure (e.g. broken transcript_fts) MUST return ErrInternalError, NOT ok=true hits=[].
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`DROP TABLE transcript_fts; CREATE TABLE transcript_fts(id);`); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()
	_, err = rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "geminiNeedle", Providers: []string{"gemini-cli"}})
	var rErr *reader.Error
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrInternalError {
		t.Fatalf("expected ErrInternalError on real FTS execution failure, got %v", err)
	}
}

func TestReader_RealV4ReadOnlyContinuousPaginationIntoDiskTail(t *testing.T) {
	_, dbPath, codexHome, _, _ := isolateReaderEnv(t)
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		t.Fatal(err)
	}
	nowISO := time.Now().UTC().Format(time.RFC3339)

	// Build a REAL v4 database using Goose UpTo(4).
	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	migFS, err := fs.Sub(spec.MigrationsFS, "v0.1/migrations")
	if err != nil {
		t.Fatal(err)
	}
	prov, err := goose.NewProvider(goose.DialectSQLite3, sqldb, migFS)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := prov.UpTo(context.Background(), 4); err != nil {
		t.Fatalf("UpTo(4): %v", err)
	}

	// Disk has 3 events (seq 1, 2, 3), while frozen v4 DB only has seq 1.
	codexID := "v4-codex-exact-1"
	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "22")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	codexFile := filepath.Join(codexDir, "rollout-2026-12-22T10-00-00-"+codexID+".jsonl")
	l1 := fmt.Sprintf(`{"timestamp":%q,"type":"session_meta","payload":{"id":%q,"cwd":"/repo/v4"}}`, nowISO, codexID)
	l2 := fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"olderEventInV4"}]}}`, nowISO)
	l3 := fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"newerEventTwoOnDisk"}]}}`, nowISO)
	l4 := fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"newerEventThreeOnDisk"}]}}`, nowISO)
	if err := os.WriteFile(codexFile, []byte(strings.Join([]string{l1, l2, l3, l4}, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err = sqldb.Exec(`INSERT INTO sessions (session_uri, driver, ownership, status, capabilities_json, updated_at) VALUES (?, 'codex', 'observed', 'stopped', '{}', 1000)`, "lap://codex/"+codexID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = sqldb.Exec(`INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at) VALUES (?, '', 1, 'user', 'message', '', '', 'olderEventInV4', ?, ?, ?, 1001)`,
		"lap://codex/"+codexID, codexFile, len(l1)+1, len(l2))
	if err != nil {
		t.Fatal(err)
	}
	sqldb.Close()

	ctx := context.Background()
	rdr := reader.New(reader.Config{DBPath: dbPath})

	// P1-4 Case A: Single wide Read(FromSeq=1, Limit=5) fills DB event + disk tail events (all 3!).
	wide, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://codex/" + codexID, FromSeq: 1, Limit: 5})
	if err != nil {
		t.Fatalf("ro_compat wide Read error: %v", err)
	}
	if len(wide.Events) != 3 || wide.Events[0].Text != "olderEventInV4" || wide.Events[1].Text != "newerEventTwoOnDisk" || wide.Events[2].Text != "newerEventThreeOnDisk" || wide.NextSeq != nil {
		t.Fatalf("expected all 3 events seamlessly across DB+disk tail, got %+v", wide)
	}

	// P1-4 Case B: Page-by-page Read(Limit=1) advances NextSeq from DB (1 -> 2) into disk tail (2 -> 3 -> nil)!
	p1, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://codex/" + codexID, FromSeq: 1, Limit: 1})
	if err != nil || len(p1.Events) != 1 || p1.NextSeq == nil || *p1.NextSeq != 2 {
		t.Fatalf("expected page 1 NextSeq=2 into disk tail, got resp=%+v err=%v", p1, err)
	}
	p2, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://codex/" + codexID, FromSeq: *p1.NextSeq, Limit: 1})
	if err != nil || len(p2.Events) != 1 || p2.Events[0].Text != "newerEventTwoOnDisk" || p2.NextSeq == nil || *p2.NextSeq != 3 {
		t.Fatalf("expected page 2 NextSeq=3, got resp=%+v err=%v", p2, err)
	}
	p3, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://codex/" + codexID, FromSeq: *p2.NextSeq, Limit: 1})
	if err != nil || len(p3.Events) != 1 || p3.Events[0].Text != "newerEventThreeOnDisk" || p3.NextSeq != nil {
		t.Fatalf("expected page 3 terminal, got resp=%+v err=%v", p3, err)
	}

	// P1-2: Disk Search jump directly to seq=3 works.
	sResp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "newerEventThreeOnDisk", Providers: []string{"codex"}})
	if err != nil || len(sResp.Hits) != 1 || sResp.Hits[0].Seq != 3 {
		t.Fatalf("expected ro_compat disk hit at seq=3, got resp=%+v err=%v", sResp, err)
	}

	// P1-7: Cancelled context during Read maps cleanly to retryable ErrTimeout.
	cCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err = rdr.Read(cCtx, reader.ReadRequest{V: 1, SessionURI: "lap://codex/" + codexID, FromSeq: 2, Limit: 1})
	var rErr *reader.Error
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrTimeout || !rErr.Retryable {
		t.Fatalf("expected retryable ErrTimeout on cancelled Read, got %v", err)
	}

	// Verify real v4 remained unmigrated.
	verifyDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	var maxVer int64
	if err := verifyDB.QueryRow(`SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`).Scan(&maxVer); err != nil {
		t.Fatal(err)
	}
	verifyDB.Close()
	if maxVer != 4 {
		t.Fatalf("expected real v4 to remain unmigrated, got %d", maxVer)
	}
}

func TestReader_SyncLockBusyPartialReason(t *testing.T) {
	_, dbPath, codexHome, _, _ := isolateReaderEnv(t)
	nowISO := time.Now().UTC().Format(time.RFC3339)

	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "22")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(codexDir, "rollout-2026-12-22T10-00-00-lock-codex-1.jsonl"), []byte(
		fmt.Sprintf(`{"timestamp":%q,"type":"session_meta","payload":{"id":"lock-codex-1","cwd":"/repo/l"}}`+"\n", nowISO)+
			fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"lockToken check"}]}}`+"\n", nowISO),
	), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := indexer.SyncAll(ctx, st, indexer.SyncOptions{Drivers: []string{"codex"}}); err != nil {
		t.Fatal(err)
	}
	st.Close()

	lock, acquired := indexer.TryAcquireSyncLock(filepath.Dir(dbPath))
	if !acquired {
		t.Fatalf("expected to acquire sync.lock")
	}
	defer lock.Release()

	rdr := reader.New(reader.Config{DBPath: dbPath})
	resp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "lockToken", Providers: []string{"codex"}})
	if err != nil {
		t.Fatalf("Search under sync.lock error: %v", err)
	}
	if !resp.Partial || len(resp.PartialReasons) == 0 || resp.PartialReasons[0] != "sync_lock_busy" {
		t.Fatalf("expected sync_lock_busy partial reason, got %+v", resp)
	}
}

func TestReader_SearchVerifiesLiveSourceSessionIDAndSubstrMatchedVia(t *testing.T) {
	_, dbPath, codexHome, _, _ := isolateReaderEnv(t)
	nowISO := time.Now().UTC().Format(time.RFC3339)

	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "22")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	codexID := "id-verify-1111"
	codexFile := filepath.Join(codexDir, "rollout-2026-12-22T10-00-00-"+codexID+".jsonl")
	original := strings.Join([]string{
		fmt.Sprintf(`{"timestamp":%q,"type":"session_meta","payload":{"id":%q,"cwd":"/repo/v"}}`, nowISO, codexID),
		fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"secretRefreshToken uniqueAlpha"}]}}`, nowISO),
	}, "\n") + "\n"
	if err := os.WriteFile(codexFile, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	rdr := reader.New(reader.Config{DBPath: dbPath})

	// P2-1: ASCII substring "RefreshToken" hits "secretRefreshToken" with matched_via == "snippet_substr".
	subResp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "RefreshToken", Providers: []string{"codex"}})
	if err != nil || len(subResp.Hits) != 1 || subResp.Hits[0].MatchedVia != "snippet_substr" {
		t.Fatalf("expected snippet_substr hit for ASCII substring, got resp=%+v err=%v", subResp, err)
	}

	// P1-2: Replace ONLY session_meta.id with same-length other ID while keeping event offset/len/content identical!
	swappedID := strings.Replace(original, codexID, "id-verify-9999", 1)
	if len(swappedID) != len(original) {
		t.Fatalf("expected equal-length session ID swap")
	}
	if err := os.WriteFile(codexFile, []byte(swappedID), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://codex/" + codexID, FromSeq: 1, Limit: 5})
	var rErr *reader.Error
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrSourceChanged {
		t.Fatalf("Read must reject file whose session_meta.id was swapped to another session, got %v", err)
	}
	swappedSearch, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "uniqueAlpha", Providers: []string{"codex"}})
	if err != nil {
		t.Fatalf("Search error: %v", err)
	}
	for _, h := range swappedSearch.Hits {
		if h.SessionURI == "lap://codex/"+codexID {
			t.Fatalf("Search must NOT return stale session %s after session_meta.id changed", codexID)
		}
	}

	// Restore original, then test same-length content overwrite -> Search MUST NOT replay overwritten secret!
	if err := os.WriteFile(codexFile, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}
	overwritten := strings.Replace(original, "secretRefreshToken", "xxxxxxxxxxxxxxxxxx", 1)
	if len(overwritten) != len(original) {
		t.Fatalf("expected equal-length overwrite")
	}
	if err := os.WriteFile(codexFile, []byte(overwritten), 0o644); err != nil {
		t.Fatal(err)
	}
	owResp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "secretRefreshToken", Providers: []string{"codex"}})
	if err != nil {
		t.Fatalf("Search after overwrite error: %v", err)
	}
	if len(owResp.Hits) != 0 {
		t.Fatalf("Search must NOT replay overwritten content from cache, got %+v", owResp.Hits)
	}

	// Delete file -> Search MUST NOT return deleted file's cached hits!
	if err := os.Remove(codexFile); err != nil {
		t.Fatal(err)
	}
	delResp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "uniqueAlpha", Providers: []string{"codex"}})
	if err != nil {
		t.Fatalf("Search after delete error: %v", err)
	}
	if len(delResp.Hits) != 0 {
		t.Fatalf("Search must NOT return deleted file's cached hits, got %+v", delResp.Hits)
	}
}

func TestReader_ClaudePerRecordSessionIDAndFilesPathOverwriteAndPostVerifyFallback(t *testing.T) {
	_, dbPath, codexHome, claudeHome, _ := isolateReaderEnv(t)
	nowISO := time.Now().UTC().Format(time.RFC3339)

	// 1. Claude session with 2 records: line 1 stays claude-sess-A, line 2 gets swapped to claude-sess-B!
	claudeDir := filepath.Join(claudeHome, "projects", "-tmp-c")
	if err := os.MkdirAll(claudeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	claudeFile := filepath.Join(claudeDir, "claude-sess-A.jsonl")
	cLine1 := fmt.Sprintf(`{"type":"user","sessionId":"claude-sess-A","cwd":"/tmp/c","uuid":"u1","timestamp":%q,"message":{"role":"user","content":"first record in A"}}`, nowISO)
	cLine2 := fmt.Sprintf(`{"type":"assistant","sessionId":"claude-sess-A","cwd":"/tmp/c","uuid":"u2","timestamp":%q,"message":{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"edit_file","input":{"file_path":"/repo/secret.go","content":"claudePerRecordNeedle"}}]}}`, nowISO)
	if err := os.WriteFile(claudeFile, []byte(cLine1+"\n"+cLine2+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	rdr := reader.New(reader.Config{DBPath: dbPath})

	// Index Claude session via Search.
	if resp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "claudePerRecordNeedle", Providers: []string{"claude-code"}}); err != nil || len(resp.Hits) != 1 {
		t.Fatalf("initial claude search failed: resp=%+v err=%v", resp, err)
	}

	// Swap ONLY line 2's sessionId to "claude-sess-B" AND set isSidechain:true (P1-1 circular-validation attack!).
	swappedSidechain := strings.Replace(cLine2, `"sessionId":"claude-sess-A"`, `"sessionId":"claude-sess-B","isSidechain":true`, 1)
	if err := os.WriteFile(claudeFile, []byte(cLine1+"\n"+swappedSidechain+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://claude-code/claude-sess-A", FromSeq: 2, Limit: 1})
	var rErr *reader.Error
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrSourceChanged {
		t.Fatalf("expected ErrSourceChanged when Claude line 2 carries isSidechain:true + sessionId:claude-sess-B, got %v", err)
	}
	swappedSearch, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "claudePerRecordNeedle", Providers: []string{"claude-code"}})
	if err != nil || len(swappedSearch.Hits) != 0 {
		t.Fatalf("Search must skip Claude record with forged isSidechain+other sessionId, got resp=%+v err=%v", swappedSearch, err)
	}

	// Restore sessionId, then perform equal-length overwrite of file_path ("/repo/secret.go" -> "/repo/public.go").
	pathOverwritten := strings.Replace(cLine2, "/repo/secret.go", "/repo/public.go", 1)
	if err := os.WriteFile(claudeFile, []byte(cLine1+"\n"+pathOverwritten+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	pathSearch, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "secret.go", Providers: []string{"claude-code"}})
	if err != nil || len(pathSearch.Hits) != 0 {
		t.Fatalf("Search must NOT return overwritten cached file_path, got resp=%+v err=%v", pathSearch, err)
	}

	// 2. Post-verification ASCII substring fallback: FTS matches a deleted Codex file ("Token"),
	// while a live Codex file only has "refreshToken". After filtering deleted FTS hit, literal supplement MUST find live file!
	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "22")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	deletedFile := filepath.Join(codexDir, "rollout-2026-12-22T10-00-00-deleted-fts-1.jsonl")
	liveFile := filepath.Join(codexDir, "rollout-2026-12-22T10-00-01-live-substr-2.jsonl")
	if err := os.WriteFile(deletedFile, []byte(
		fmt.Sprintf(`{"timestamp":%q,"type":"session_meta","payload":{"id":"deleted-fts-1","cwd":"/repo/d"}}`+"\n", nowISO)+
			fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"exact Token match in deleted file"}]}}`+"\n", nowISO),
	), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(liveFile, []byte(
		fmt.Sprintf(`{"timestamp":%q,"type":"session_meta","payload":{"id":"live-substr-2","cwd":"/repo/l"}}`+"\n", nowISO)+
			fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"only refreshToken exists in live file"}]}}`+"\n", nowISO),
	), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "Token", Providers: []string{"codex"}}); err != nil {
		t.Fatalf("seed search error: %v", err)
	}
	if err := os.Remove(deletedFile); err != nil {
		t.Fatal(err)
	}
	postResp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "Token", Providers: []string{"codex"}})
	if err != nil || len(postResp.Hits) != 1 || postResp.Hits[0].SessionURI != "lap://codex/live-substr-2" || postResp.Hits[0].MatchedVia != "snippet_substr" {
		t.Fatalf("expected post-verification literal fallback to find live-substr-2, got resp=%+v err=%v", postResp, err)
	}
}

func TestReader_OpenCodeSQLiteSearchReadAndDeleteProtection(t *testing.T) {
	tmp, dbPath, _, _, _ := isolateReaderEnv(t)
	ocDir := filepath.Join(tmp, "opencode")
	if err := os.MkdirAll(ocDir, 0o755); err != nil {
		t.Fatal(err)
	}
	ocDBPath := filepath.Join(ocDir, "opencode.db")
	ocDB, err := sql.Open("sqlite", ocDBPath)
	if err != nil {
		t.Fatal(err)
	}
	longOC := "openCodeNeedle " + strings.Repeat("Z", 5000) + "_OC_TAIL"
	msgData, _ := json.Marshal(map[string]any{"content": longOC})
	_, err = ocDB.Exec(`
		CREATE TABLE session_v2 (id TEXT PRIMARY KEY, directory TEXT, title TEXT, time_updated INTEGER);
		CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT, type TEXT, seq INTEGER, time_created INTEGER, data TEXT);
		INSERT INTO session_v2 VALUES ('oc-sess-1', '/repo/oc', 'OpenCode Test', 1797940000000);
		INSERT INTO session_message VALUES ('oc-msg-1', 'oc-sess-1', 'user', 1, 1797940000001, ?);
	`, string(msgData))
	ocDB.Close()
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	rdr := reader.New(reader.Config{DBPath: dbPath})

	// 1. Search & Read succeed for OpenCode SQLite rows (RawLen==0) and hydrate full >4096B text!
	sResp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "openCodeNeedle", Providers: []string{"opencode"}})
	if err != nil || len(sResp.Hits) != 1 || sResp.Hits[0].SessionURI != "lap://opencode/oc-sess-1" {
		t.Fatalf("expected OpenCode SQLite Search hit, got resp=%+v err=%v", sResp, err)
	}
	rResp, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://opencode/oc-sess-1", FromSeq: 1, Limit: 5, MaxChars: 16_000})
	if err != nil || len(rResp.Events) != 1 || rResp.Events[0].Text != longOC || rResp.Events[0].Truncated {
		t.Fatalf("expected full hydrated OpenCode SQLite event, got resp=%+v err=%v", rResp, err)
	}

	// 2. Deleting the row from OpenCode SQLite filters Search and fails Read with ErrSourceChanged!
	ocDB, err = sql.Open("sqlite", ocDBPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ocDB.Exec(`DELETE FROM session_message WHERE id = 'oc-msg-1'`); err != nil {
		ocDB.Close()
		t.Fatal(err)
	}
	ocDB.Close()

	delRowSearch, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "openCodeNeedle", Providers: []string{"opencode"}})
	if err != nil || len(delRowSearch.Hits) != 0 {
		t.Fatalf("expected 0 hits after deleting OpenCode SQLite row, got resp=%+v err=%v", delRowSearch, err)
	}
	_, err = rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://opencode/oc-sess-1", FromSeq: 1, Limit: 5})
	var rErr *reader.Error
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrSourceChanged {
		t.Fatalf("expected ErrSourceChanged after deleting OpenCode row, got %v", err)
	}

	// 3. Deleting the OpenCode DB file itself also fails Read with ErrSourceChanged.
	if err := os.Remove(ocDBPath); err != nil {
		t.Fatal(err)
	}
	_, err = rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://opencode/oc-sess-1", FromSeq: 1, Limit: 5})
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrSourceChanged {
		t.Fatalf("expected ErrSourceChanged after deleting OpenCode DB, got %v", err)
	}
}

func TestReader_GeminiLongSessionMultipartAndGrokBotReplica(t *testing.T) {
	tmp, dbPath, _, _, geminiHome := isolateReaderEnv(t)

	// 1. Real Gemini chat >1 MiB (260 messages x 4200B) + multi-part content array.
	gemChatDir := filepath.Join(geminiHome, "tmp", "proj-hash", "chats")
	if err := os.MkdirAll(gemChatDir, 0o755); err != nil {
		t.Fatal(err)
	}
	msgs := []any{
		map[string]any{
			"type": "user",
			"content": []any{
				map[string]any{"text": "geminiMultipartNeedle"},
				map[string]any{"text": "secondPartContext"},
			},
		},
	}
	filler := strings.Repeat("F", 4200)
	for i := 0; i < 260; i++ {
		msgs = append(msgs, map[string]any{"type": "assistant", "content": fmt.Sprintf("msg-%d %s", i, filler)})
	}
	gemDoc, _ := json.Marshal(map[string]any{"sessionId": "gem-long-1", "cwd": "/repo/gem", "messages": msgs})
	if len(gemDoc) <= 1024*1024 {
		t.Fatalf("expected >1 MiB Gemini chat file, got %d bytes", len(gemDoc))
	}
	gemFile := filepath.Join(gemChatDir, "session-gem-long-1.json")
	if err := os.WriteFile(gemFile, gemDoc, 0o644); err != nil {
		t.Fatal(err)
	}

	// 2. Real Grok Bot replica JSON blob (RawOffset=0, RawLen=0 in SQLite).
	grokAppSupport := filepath.Join(tmp, "grok-app")
	grokHome := filepath.Join(tmp, "grok-home")
	persistDir := filepath.Join(grokAppSupport, "sand-client-persistence")
	if err := os.MkdirAll(persistDir, 0o755); err != nil {
		t.Fatal(err)
	}
	agentID := "grok-agent-1"
	replicaKey := "sand.client.slice.account.grok%7Cuser_1.transcript.replicas." + agentID
	replicaName := strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString([]byte(replicaKey))) + ".blob"
	replicaPath := filepath.Join(persistDir, replicaName)
	replicaJSON := `{"schemaVersion":1,"value":{"persistedAt":1796726001000,"entries":[{"kind":"message","id":"m1","role":"user","content":"Check grokStagingDeploy","timestampMs":1796726000100,"requestId":"req-1","seq":1},{"kind":"send-message","id":"m2","message":{"type":"text","content":"Grok staging deploy is green."},"timestampMs":1796726000200,"requestId":"req-2","seq":2}]}}`
	if err := os.WriteFile(replicaPath, []byte(replicaJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", grokAppSupport)
	t.Setenv("LAP_GROKBOT_HOME", grokHome)
	t.Setenv("LAP_GROKBOT_SKIP_APP_BUNDLE", "1")

	ctx := context.Background()
	rdr := reader.New(reader.Config{DBPath: dbPath})

	// Gemini >1 MiB + multi-part Search & Read succeed!
	gSearch, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "geminiMultipartNeedle", Providers: []string{"gemini"}})
	if err != nil || len(gSearch.Hits) != 1 || gSearch.Hits[0].SessionURI != "lap://gemini-cli/gem-long-1" {
		t.Fatalf("expected >1MiB multi-part Gemini Search hit, got resp=%+v err=%v", gSearch, err)
	}
	gRead, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://gemini-cli/gem-long-1", FromSeq: 1, Limit: 2, MaxChars: 16_000})
	if err != nil || len(gRead.Events) != 2 || gRead.Events[0].Text != "geminiMultipartNeedle\nsecondPartContext" || !strings.HasSuffix(gRead.Events[1].Text, filler) {
		t.Fatalf("expected >1MiB multi-part Gemini Read to succeed, got resp=%+v err=%v", gRead, err)
	}

	// Grok Bot Search & Read succeed despite RawLen==0!
	gbSearch, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "grokStagingDeploy", Providers: []string{"grok-bot"}})
	if err != nil || len(gbSearch.Hits) != 1 || gbSearch.Hits[0].SessionURI != "lap://grok-bot/"+agentID {
		t.Fatalf("expected Grok Bot Search hit, got resp=%+v err=%v", gbSearch, err)
	}
	gbRead, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://grok-bot/" + agentID, FromSeq: 1, Limit: 5})
	if err != nil || len(gbRead.Events) != 2 || gbRead.Events[0].Text != "Check grokStagingDeploy" || gbRead.Events[1].Text != "Grok staging deploy is green." {
		t.Fatalf("expected Grok Bot Read to return both events, got resp=%+v err=%v", gbRead, err)
	}

	// Deleting Grok Bot replica blob filters Search and fails Read with ErrSourceChanged.
	if err := os.Remove(replicaPath); err != nil {
		t.Fatal(err)
	}
	gbDelSearch, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "grokStagingDeploy", Providers: []string{"grok-bot"}})
	if err != nil || len(gbDelSearch.Hits) != 0 {
		t.Fatalf("expected 0 Grok Bot hits after deleting replica, got resp=%+v err=%v", gbDelSearch, err)
	}
	_, err = rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://grok-bot/" + agentID, FromSeq: 1, Limit: 5})
	var rErr *reader.Error
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrSourceChanged {
		t.Fatalf("expected ErrSourceChanged after deleting Grok Bot replica, got %v", err)
	}
}

func TestReader_PR6ReviewFixes_ColdReadTailContinuationBudgetErrorsValidationAndRace(t *testing.T) {
	ctx := context.Background()
	tmp, dbPath, codexHome, _, _ := isolateReaderEnv(t)

	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "22")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	sid := "55555555-6666-7777-8888-999999999999"
	sessionURI := "lap://codex/" + sid
	rolloutPath := filepath.Join(codexDir, "rollout-2026-12-22T10-00-00-"+sid+".jsonl")
	initial := strings.Join([]string{
		`{"timestamp":"2026-12-22T10:00:00Z","type":"session_meta","payload":{"id":"` + sid + `","cwd":"/repo/pr6"}}`,
		`{"timestamp":"2026-12-22T10:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"pr6FirstEvent"}]}}`,
		`{"timestamp":"2026-12-22T10:00:02Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"pr6SecondEvent"}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(rolloutPath, []byte(initial), 0o644); err != nil {
		t.Fatal(err)
	}

	rdr := reader.New(reader.Config{DBPath: dbPath})

	// 1. Cold Read without state.db must NOT create state.db or parent dir, and must NOT set db_version_unsupported.
	coldResp, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: sessionURI, FromSeq: 1, Limit: 5})
	if err != nil {
		t.Fatalf("cold Read error: %v", err)
	}
	if coldResp.DBMode != "disk_fallback" || len(coldResp.Events) != 2 || coldResp.Partial {
		t.Fatalf("unexpected cold Read response: %+v", coldResp)
	}
	if _, statErr := os.Stat(filepath.Dir(dbPath)); !os.IsNotExist(statErr) {
		t.Fatalf("cold Read must not create state.db directory, stat err=%v", statErr)
	}

	// 2. Empty existing session (session_meta only, 0 events) returns Ok=true Events=[] at fromSeq=1;
	// truly missing session returns ErrSessionNotFound.
	emptyID := "eeeeeeee-1111-2222-3333-444444444444"
	emptyPath := filepath.Join(codexDir, "rollout-2026-12-22T10-00-00-"+emptyID+".jsonl")
	if err := os.WriteFile(emptyPath, []byte(`{"type":"session_meta","payload":{"id":"`+emptyID+`","cwd":"/repo/empty"}}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	emptyResp, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://codex/" + emptyID, FromSeq: 1, Limit: 5})
	if err != nil || !emptyResp.Ok || len(emptyResp.Events) != 0 {
		t.Fatalf("expected empty existing session to return ok=true events=[], got resp=%+v err=%v", emptyResp, err)
	}
	_, err = rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://codex/does-not-exist-9999", FromSeq: 1, Limit: 5})
	var rErr *reader.Error
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrSessionNotFound {
		t.Fatalf("expected ErrSessionNotFound for missing session, got %v", err)
	}

	// 3. Normal rw_indexed Read must also continue into newly appended disk tail events past DB maxSeq.
	sResp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "pr6FirstEvent", Providers: []string{"codex"}})
	if err != nil || len(sResp.Hits) != 1 {
		t.Fatalf("initial Search failed: resp=%+v err=%v", sResp, err)
	}
	f, err := os.OpenFile(rolloutPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"timestamp":"2026-12-22T10:05:00Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"pr6AppendedTailEvent"}]}}` + "\n"); err != nil {
		f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	rwTailResp, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: sessionURI, FromSeq: 1, Limit: 10})
	if err != nil || rwTailResp.DBMode != "rw_indexed" || len(rwTailResp.Events) != 3 || rwTailResp.Events[2].Text != "pr6AppendedTailEvent" {
		t.Fatalf("expected rw_indexed Read to continue into disk tail, got resp=%+v err=%v", rwTailResp, err)
	}
	rwPastResp, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: sessionURI, FromSeq: 3, Limit: 5})
	if err != nil || len(rwPastResp.Events) != 1 || rwPastResp.Events[0].Text != "pr6AppendedTailEvent" {
		t.Fatalf("expected rw_indexed Read(from_seq=3) to read disk tail, got resp=%+v err=%v", rwPastResp, err)
	}

	// 4. Short deadline (<= 400ms) skips sync rather than starving Search and returns indexed hits with sync_budget_exceeded.
	shortResp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "pr6FirstEvent", Providers: []string{"codex"}, DeadlineMs: 250})
	if err != nil || len(shortResp.Hits) != 1 || !shortResp.Partial {
		t.Fatalf("expected short-deadline Search to return indexed hits with sync_budget_exceeded, got resp=%+v err=%v", shortResp, err)
	}
	foundBudgetReason := false
	for _, reason := range shortResp.PartialReasons {
		if reason == "sync_budget_exceeded" {
			foundBudgetReason = true
		}
	}
	if !foundBudgetReason {
		t.Fatalf("expected sync_budget_exceeded in PartialReasons, got %v", shortResp.PartialReasons)
	}

	// 5. Incompatible DB + non-JSONL provider (opencode) returns ErrAllSourcesUnavailable (not ErrSessionNotFound).
	corruptDB := filepath.Join(tmp, "corrupt.db")
	if err := os.WriteFile(corruptDB, []byte("not sqlite"), 0o600); err != nil {
		t.Fatal(err)
	}
	corruptRdr := reader.New(reader.Config{DBPath: corruptDB})
	_, err = corruptRdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: "lap://opencode/oc-1", FromSeq: 1, Limit: 5})
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrAllSourcesUnavailable {
		t.Fatalf("expected ErrAllSourcesUnavailable for non-JSONL provider on corrupt DB, got %v", err)
	}

	// 6. Validation errors (unsupported version, negative bounds) + MaxChars clipping + zero-value &Reader{}.
	for _, bad := range []error{
		func() error { _, e := rdr.Search(ctx, reader.SearchRequest{V: 2, Query: "ok"}); return e }(),
		func() error { _, e := rdr.Read(ctx, reader.ReadRequest{V: 0, SessionURI: sessionURI}); return e }(),
	} {
		if !errors.As(bad, &rErr) || rErr.Code != reader.ErrUnsupportedVersion {
			t.Fatalf("expected ErrUnsupportedVersion, got %v", bad)
		}
	}
	for _, bad := range []error{
		func() error { _, e := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "ok", Limit: -1}); return e }(),
		func() error { _, e := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: sessionURI, MaxChars: -10}); return e }(),
		func() error { _, e := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: sessionURI, DeadlineMs: -5}); return e }(),
	} {
		if !errors.As(bad, &rErr) || rErr.Code != reader.ErrInvalidRequest {
			t.Fatalf("expected ErrInvalidRequest for negative parameter, got %v", bad)
		}
	}

	// Zero-value Reader uses default 8s timeout (does not silently clamp to 100ms).
	zeroRdr := &reader.Reader{}
	if _, err := zeroRdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: sessionURI, FromSeq: 1, Limit: 1}); err != nil {
		t.Fatalf("zero-value Reader Read error: %v", err)
	}

	// 7. Concurrent Search + Read race check.
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if _, e := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "pr6FirstEvent", Providers: []string{"codex"}}); e != nil {
				errs <- e
			}
		}()
		go func() {
			defer wg.Done()
			if _, e := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: sessionURI, FromSeq: 1, Limit: 5}); e != nil {
				errs <- e
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("concurrent Search/Read error: %v", e)
	}
}

func TestReader_AllowWritableLegacyTranscriptSchema_OptInBoundariesAndIncrementalSync(t *testing.T) {
	ctx := context.Background()

	buildLegacySchemaDB := func(t *testing.T, targetPath string, targetVer int64) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(targetPath), 0o700); err != nil {
			t.Fatal(err)
		}
		rawDB, err := sql.Open("sqlite", targetPath)
		if err != nil {
			t.Fatal(err)
		}
		defer rawDB.Close()
		migFS, err := fs.Sub(spec.MigrationsFS, "v0.1/migrations")
		if err != nil {
			t.Fatal(err)
		}
		provider, err := goose.NewProvider(goose.DialectSQLite3, rawDB, migFS)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := provider.UpTo(ctx, targetVer); err != nil {
			t.Fatalf("UpTo(%d): %v", targetVer, err)
		}
	}

	tmp, dbPath, codexHome, _, _ := isolateReaderEnv(t)
	buildLegacySchemaDB(t, dbPath, 8)

	// Seed v8 DB with an older historical session that fills limit=1 for "legacy_v8_limit_token".
	oldID := "11111111-2222-3333-4444-555555555555"
	oldURI := "lap://codex/" + oldID
	oldDir := filepath.Join(codexHome, "sessions", "2026", "12", "20")
	if err := os.MkdirAll(oldDir, 0o755); err != nil {
		t.Fatal(err)
	}
	oldFile := filepath.Join(oldDir, "rollout-2026-12-20T10-00-00-"+oldID+".jsonl")
	oldLine1 := `{"timestamp":"2026-12-20T10:00:00Z","type":"session_meta","payload":{"id":"` + oldID + `","cwd":"/tmp/old-repo"}}`
	oldLine2 := `{"timestamp":"2026-12-20T10:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"historical mention of legacy_v8_limit_token once"}]}}`
	oldBody := oldLine1 + "\n" + oldLine2 + "\n"
	if err := os.WriteFile(oldFile, []byte(oldBody), 0o600); err != nil {
		t.Fatal(err)
	}
	oldInfo, err := os.Stat(oldFile)
	if err != nil {
		t.Fatal(err)
	}

	nowMs := time.Now().UnixMilli()
	rawV8, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawV8.Exec(`
		INSERT INTO sessions (session_uri, driver, ownership, cwd, status, capabilities_json, updated_at)
		VALUES (?, 'codex', 'observed', '/tmp/old-repo', 'stopped', '{}', ?)
	`, oldURI, nowMs-60_000); err != nil {
		t.Fatal(err)
	}
	if _, err := rawV8.Exec(`
		INSERT INTO transcript_sources (source_id, driver, session_uri, source_kind, locator, cursor_token, mtime_ms)
		VALUES (?, 'codex', ?, 'jsonl', ?, ?, ?),
		       (?, 'codex', ?, 'codex_jsonl_upgrade_v1', ?, ?, ?)
	`,
		"codex:jsonl:"+oldFile, oldURI, oldFile, fmt.Sprintf("%d", oldInfo.Size()), oldInfo.ModTime().UnixMilli(),
		"codex:jsonl_upgrade_v1:"+oldFile, oldURI, oldFile, fmt.Sprintf("%d", oldInfo.Size()), oldInfo.ModTime().UnixMilli(),
	); err != nil {
		t.Fatal(err)
	}
	if _, err := rawV8.Exec(`
		INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
		VALUES (?, 't1', 1, 'user', 'message', '', '', 'historical mention of legacy_v8_limit_token once', ?, ?, ?, ?)
	`, oldURI, oldFile, len(oldLine1)+1, len(oldLine2), nowMs-60_000); err != nil {
		t.Fatal(err)
	}
	_ = rawV8.Close()

	// Append a brand-new, MORE relevant Codex session on disk (higher term frequency + newer).
	newID := "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	newURI := "lap://codex/" + newID
	newDir := filepath.Join(codexHome, "sessions", "2026", "12", "28")
	if err := os.MkdirAll(newDir, 0o755); err != nil {
		t.Fatal(err)
	}
	newFile := filepath.Join(newDir, "rollout-2026-12-28T16-00-00-"+newID+".jsonl")
	newLines := strings.Join([]string{
		`{"timestamp":"2026-12-28T16:00:00Z","type":"session_meta","payload":{"id":"` + newID + `","cwd":"/tmp/new-repo"}}`,
		`{"timestamp":"2026-12-28T16:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"legacy_v8_limit_token legacy_v8_limit_token legacy_v8_limit_token brand new session"}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(newFile, []byte(newLines), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Default Reader (AllowWritableLegacyTranscriptSchema: false): MUST stay ro_compat and NOT write to v8 DB.
	defRdr := reader.New(reader.Config{DBPath: dbPath})
	defResp, err := defRdr.Search(ctx, reader.SearchRequest{V: 1, Query: "legacy_v8_limit_token", Providers: []string{"codex"}, Limit: 1})
	if err != nil {
		t.Fatalf("default v8 Search: %v", err)
	}
	if defResp.DBMode != string(store.ReaderDBModeROCompat) {
		t.Fatalf("default v8 Search must stay ro_compat, got %q", defResp.DBMode)
	}
	if len(defResp.Hits) != 1 || defResp.Hits[0].SessionURI != oldURI {
		t.Fatalf("default ro_compat limit=1 expected only legacy hit %s, got %+v", oldURI, defResp.Hits)
	}

	// 2. Explicit ReadOnly OpenForReader even with AllowWritableLegacyTranscriptSchema: true MUST stay ro_compat.
	roSt, roMode, err := store.OpenForReader(ctx, dbPath, store.OpenForReaderOpts{ReadOnly: true, AllowWritableLegacyTranscriptSchema: true})
	if err != nil || roMode != store.ReaderDBModeROCompat {
		t.Fatalf("ReadOnly + AllowWritableLegacyTranscriptSchema must stay ro_compat, got mode=%s err=%v", roMode, err)
	}
	_ = roSt.Close()

	// 2b. Omitted DBPath (ambient LAP_HOME default store) MUST ignore AllowWritableLegacyTranscriptSchema and stay ro_compat!
	ambientRdr := reader.New(reader.Config{AllowWritableLegacyTranscriptSchema: true})
	ambientResp, err := ambientRdr.Search(ctx, reader.SearchRequest{V: 1, Query: "legacy_v8_limit_token", Providers: []string{"codex"}, Limit: 1})
	if err != nil {
		t.Fatalf("ambient v8 Search: %v", err)
	}
	if ambientResp.DBMode != string(store.ReaderDBModeROCompat) {
		t.Fatalf("omitted DBPath must ignore AllowWritableLegacyTranscriptSchema and stay ro_compat, got %q", ambientResp.DBMode)
	}

	// 3. Opt-in Relay Reader (AllowWritableLegacyTranscriptSchema: true + explicit DBPath): opens v8 writable in native v8 format,
	//    indexes the new Codex session, surfaces it even under limit=1, keeps historical session searchable,
	//    and leaves schema strictly at v8 (no migration!).
	optRdr := reader.New(reader.Config{DBPath: dbPath, AllowWritableLegacyTranscriptSchema: true})
	optResp, err := optRdr.Search(ctx, reader.SearchRequest{V: 1, Query: "legacy_v8_limit_token", Providers: []string{"codex"}, Limit: 1})
	if err != nil {
		t.Fatalf("opt-in v8 Search(limit=1): %v", err)
	}
	if optResp.DBMode != string(store.ReaderDBModeRWIndexed) {
		t.Fatalf("opt-in v8 Search must open rw_indexed, got %q (partial=%v)", optResp.DBMode, optResp.PartialReasons)
	}
	if len(optResp.Hits) != 1 || optResp.Hits[0].SessionURI != newURI {
		t.Fatalf("opt-in v8 Search(limit=1) expected newly indexed more-relevant session %s, got %+v", newURI, optResp.Hits)
	}

	// Verify BOTH new and historical sessions are in the v8 DB & readable, and schema stayed v8!
	bothResp, err := optRdr.Search(ctx, reader.SearchRequest{V: 1, Query: "legacy_v8_limit_token", Providers: []string{"codex"}, Limit: 5})
	if err != nil || len(bothResp.Hits) != 2 {
		t.Fatalf("expected both new and historical hits in v8 DB, got %+v err=%v", bothResp, err)
	}
	// Read remains strictly read-only (ro_compat on v8) and returns exact events for both sessions.
	for _, uri := range []string{oldURI, newURI} {
		rResp, err := optRdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: uri, FromSeq: 1, Limit: 5})
		if err != nil || !rResp.Ok || len(rResp.Events) == 0 {
			t.Fatalf("Read(%s) on v8 failed: resp=%+v err=%v", uri, rResp, err)
		}
		if rResp.DBMode != string(store.ReaderDBModeROCompat) {
			t.Fatalf("Read(%s) on v8 must stay ro_compat (read-only), got %q", uri, rResp.DBMode)
		}
	}

	chkDB, err := sql.Open("sqlite", "file:"+store.EscapeSQLiteURIPath(dbPath)+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	var ver int64
	if err := chkDB.QueryRow(`SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`).Scan(&ver); err != nil || ver != 8 {
		_ = chkDB.Close()
		t.Fatalf("expected DB schema strictly preserved at v8, got %d err=%v", ver, err)
	}
	_ = chkDB.Close()

	// 4. v4..v7 DB MUST remain ro_compat even when AllowWritableLegacyTranscriptSchema is true!
	v7Path := filepath.Join(tmp, "v7", "state.db")
	buildLegacySchemaDB(t, v7Path, 7)
	v7Rdr := reader.New(reader.Config{DBPath: v7Path, AllowWritableLegacyTranscriptSchema: true})
	v7Resp, err := v7Rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "legacy_v8_limit_token", Providers: []string{"codex"}, Limit: 5})
	if err != nil {
		t.Fatalf("v7 Search: %v", err)
	}
	if v7Resp.DBMode != string(store.ReaderDBModeROCompat) {
		t.Fatalf("v7 DB must remain ro_compat even with AllowWritableLegacyTranscriptSchema=true, got %q", v7Resp.DBMode)
	}
}

func TestReader_AutoCompactsColdRowsAcrossSearches(t *testing.T) {
	ctx := context.Background()
	tmp, dbPath, codexHome, _, _ := isolateReaderEnv(t)

	// Create a real Codex session file with a compressible message so Reader hydration passes end-to-end.
	nowISO := time.Now().UTC().Format(time.RFC3339)
	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "28")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	payload := strings.Repeat("auto compact reader compressible transcript segment ", 18)
	coldText := "cold_auto_compact_probe_token " + payload
	codexFile := filepath.Join(codexDir, "rollout-2026-12-28T10-00-00-auto-compact-1.jsonl")
	codexLines := strings.Join([]string{
		fmt.Sprintf(`{"timestamp":%q,"type":"session_meta","payload":{"id":"auto-compact-1","cwd":%q}}`, nowISO, tmp),
		fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":%q}]}}`, nowISO, coldText),
	}, "\n") + "\n"
	if err := os.WriteFile(codexFile, []byte(codexLines), 0o644); err != nil {
		t.Fatal(err)
	}

	// First search syncs the real Codex session into a fresh normalized v9 DB (still within 5,000-row hot window).
	rdr := reader.New(reader.Config{DBPath: dbPath})
	resp1, err := rdr.Search(ctx, reader.SearchRequest{
		V:         1,
		Query:     "cold_auto_compact_probe_token",
		Providers: []string{"codex"},
		Limit:     5,
	})
	if err != nil {
		t.Fatalf("initial Reader.Search failed: %v", err)
	}
	if len(resp1.Hits) != 1 || resp1.DBMode != string(store.ReaderDBModeRWIndexed) {
		t.Fatalf("expected 1 hit in rw_indexed mode, got mode=%q hits=%+v", resp1.DBMode, resp1.Hits)
	}

	// Push the real session's event outside the 5,000-event hot window by inserting 5,020 newer events.
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	events := make([]*store.TranscriptEvent, 0, 5020)
	for i := 1; i <= 5020; i++ {
		events = append(events, &store.TranscriptEvent{
			SessionURI:  "lap://claude/auto-reader-filler",
			Seq:         i,
			Role:        "tool",
			Kind:        "tool_result",
			TextSnippet: payload,
			RawFile:     filepath.Join(tmp, "filler.jsonl"),
			RawOffset:   int64(i * 1024),
			RawLen:      1024,
			CreatedAt:   int64(10000 + i),
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	_ = st.Close()

	// With LAP_DISABLE_AUTO_COMPACT=1, Search must NOT compress any rows.
	t.Setenv("LAP_DISABLE_AUTO_COMPACT", "1")
	if _, err := rdr.Search(ctx, reader.SearchRequest{
		V:         1,
		Query:     "cold_auto_compact_probe_token",
		Providers: []string{"codex"},
		Limit:     5,
	}); err != nil {
		t.Fatalf("Reader.Search with auto-compact disabled failed: %v", err)
	}
	countCompressed := func() int {
		t.Helper()
		chkDB, err := sql.Open("sqlite", "file:"+store.EscapeSQLiteURIPath(dbPath)+"?mode=ro")
		if err != nil {
			t.Fatal(err)
		}
		defer chkDB.Close()
		var n int
		if err := chkDB.QueryRow(`SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 1`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := countCompressed(); n != 0 {
		t.Fatalf("expected 0 compressed rows when LAP_DISABLE_AUTO_COMPACT=1, got %d", n)
	}

	// Re-enable auto-compact: Search automatically compresses all 21 cold rows and still returns the cold hit!
	t.Setenv("LAP_DISABLE_AUTO_COMPACT", "")
	resp2, err := rdr.Search(ctx, reader.SearchRequest{
		V:         1,
		Query:     "cold_auto_compact_probe_token",
		Providers: []string{"codex"},
		Limit:     5,
	})
	if err != nil {
		t.Fatalf("Reader.Search with auto-compact enabled failed: %v", err)
	}
	if resp2.DBMode != string(store.ReaderDBModeRWIndexed) || len(resp2.PartialReasons) != 0 {
		t.Fatalf("expected clean rw_indexed search, got mode=%q partial=%v", resp2.DBMode, resp2.PartialReasons)
	}
	if len(resp2.Hits) != 1 || !strings.Contains(resp2.Hits[0].Snippet, "cold_auto_compact_probe_token") {
		t.Fatalf("expected cold hit with decoded snippet after auto-compact, got %+v", resp2.Hits)
	}
	if n := countCompressed(); n != 21 {
		t.Fatalf("expected 21 cold rows auto-compressed by Reader.Search, got %d", n)
	}
}

func TestReader_AutoCompactDecoupledFromSyncLockAndOnOffComparison(t *testing.T) {
	ctx := context.Background()
	tmp, dbPath, codexHome, claudeHome, _ := isolateReaderEnv(t)

	// 1. Seed a normalized DB with 1 real Codex session + 5,320 filler rows (~321 cold rows backlog).
	nowISO := time.Now().UTC().Format(time.RFC3339)
	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "28")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	payload := strings.Repeat("concurrent decouple reader compressible segment ", 18)
	codexFile := filepath.Join(codexDir, "rollout-2026-12-28T11-00-00-decouple-codex-1.jsonl")
	if err := os.WriteFile(codexFile, []byte(strings.Join([]string{
		fmt.Sprintf(`{"timestamp":%q,"type":"session_meta","payload":{"id":"decouple-codex-1","cwd":%q}}`, nowISO, tmp),
		fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":%q}]}}`, nowISO, "decouple_codex_tok "+payload),
	}, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	rdr := reader.New(reader.Config{DBPath: dbPath})
	if _, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "decouple_codex_tok", Providers: []string{"codex"}, Limit: 5}); err != nil {
		t.Fatalf("seed search: %v", err)
	}
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	events := make([]*store.TranscriptEvent, 0, 5320)
	for i := 1; i <= 5320; i++ {
		events = append(events, &store.TranscriptEvent{
			SessionURI:  "lap://codex/decouple-filler",
			Seq:         i,
			Role:        "tool",
			Kind:        "tool_result",
			TextSnippet: payload,
			RawFile:     filepath.Join(tmp, "filler-decouple.jsonl"),
			RawOffset:   int64(i * 1024),
			RawLen:      1024,
			CreatedAt:   int64(10000 + i),
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	_ = st.Close()

	// Clone identical backlog DB for auto-compact OFF vs ON apples-to-apples comparison.
	dbOff := filepath.Join(tmp, "lap-off", "state.db")
	if err := os.MkdirAll(filepath.Dir(dbOff), 0o700); err != nil {
		t.Fatal(err)
	}
	rawBytes, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dbOff, rawBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	// 2. Write a brand-new Claude session file and use a real barrier inside CompactTranscriptSnippets
	//    to prove Reader.Search(codex) is actively compacting while concurrent Reader.Search(claude)
	//    acquires sync.lock, indexes the new Claude session, and returns zero sync_lock_busy/partial!
	claudeProj := filepath.Join(claudeHome, "projects", "-tmp-decouple")
	if err := os.MkdirAll(claudeProj, 0o755); err != nil {
		t.Fatal(err)
	}
	claudeFile := filepath.Join(claudeProj, "new-claude-live-1.jsonl")
	claudeLine := fmt.Sprintf(`{"type":"user","sessionId":"new-claude-live-1","cwd":%q,"timestamp":%q,"message":{"role":"user","content":"brand_new_claude_concurrent_tok hello"}}`+"\n", tmp, nowISO)
	if err := os.WriteFile(claudeFile, []byte(claudeLine), 0o644); err != nil {
		t.Fatal(err)
	}

	inCompaction := make(chan struct{})
	releaseCompaction := make(chan struct{})
	var hookOnce sync.Once
	restoreHook := store.SetCompactBatchTestHookForTesting(func() {
		hookOnce.Do(func() {
			close(inCompaction)
			<-releaseCompaction
		})
	})
	defer restoreHook()

	var codexResp *reader.SearchResponse
	var codexErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		codexResp, codexErr = rdr.Search(ctx, reader.SearchRequest{
			V:         1,
			Query:     "decouple_codex_tok",
			Providers: []string{"codex"},
			Limit:     5,
		})
	}()

	// Wait until Codex Reader.Search is provably paused INSIDE its post-query auto-compaction!
	select {
	case <-inCompaction:
	case <-time.After(5 * time.Second):
		close(releaseCompaction)
		t.Fatal("timed out waiting for Codex Reader.Search to enter auto-compaction barrier")
	}

	claudeResp, claudeErr := rdr.Search(ctx, reader.SearchRequest{
		V:         1,
		Query:     "brand_new_claude_concurrent_tok",
		Providers: []string{"claude"},
		Limit:     5,
	})
	close(releaseCompaction)
	wg.Wait()
	restoreHook()

	if codexErr != nil || codexResp.Partial || len(codexResp.Hits) != 1 {
		t.Fatalf("Codex Search unexpected: resp=%+v err=%v", codexResp, codexErr)
	}
	if claudeErr != nil {
		t.Fatalf("concurrent Claude Search during active Codex auto-compaction failed: %v", claudeErr)
	}
	if claudeResp.Partial || len(claudeResp.PartialReasons) != 0 {
		t.Fatalf("concurrent Claude Search must NOT suffer sync_lock_busy/partial during compaction, got partial=%v reasons=%v",
			claudeResp.Partial, claudeResp.PartialReasons)
	}
	if len(claudeResp.Hits) != 1 || !strings.Contains(claudeResp.Hits[0].Snippet, "brand_new_claude_concurrent_tok") {
		t.Fatalf("expected brand-new Claude session hit during active compaction, got %+v", claudeResp.Hits)
	}

	// 3. Same-DB auto-compact OFF vs ON comparison across backlog drain and cooldown.
	countCompressedAt := func(p string) int {
		t.Helper()
		db, err := sql.Open("sqlite", "file:"+store.EscapeSQLiteURIPath(p)+"?mode=ro")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 1`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	t.Setenv("LAP_DISABLE_AUTO_COMPACT", "1")
	rdrOff := reader.New(reader.Config{DBPath: dbOff})
	for i := 0; i < 6; i++ {
		resp, err := rdrOff.Search(ctx, reader.SearchRequest{V: 1, Query: "decouple_codex_tok", Providers: []string{"codex"}, Limit: 5})
		if err != nil || resp.Partial || len(resp.Hits) != 1 {
			t.Fatalf("OFF search #%d unexpected: resp=%+v err=%v", i, resp, err)
		}
	}
	if n := countCompressedAt(dbOff); n != 0 {
		t.Fatalf("expected 0 compressed rows with LAP_DISABLE_AUTO_COMPACT=1, got %d", n)
	}

	t.Setenv("LAP_DISABLE_AUTO_COMPACT", "")
	for i := 0; i < 10; i++ {
		resp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "decouple_codex_tok", Providers: []string{"codex"}, Limit: 5})
		if err != nil || resp.Partial || len(resp.Hits) != 1 {
			t.Fatalf("ON search #%d unexpected: resp=%+v err=%v", i, resp, err)
		}
	}
	if n := countCompressedAt(dbPath); n < 321 {
		t.Fatalf("expected ON searches to drain full cold backlog (>=321 compressed), got %d", n)
	}
}
