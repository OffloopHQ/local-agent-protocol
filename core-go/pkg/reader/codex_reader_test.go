package reader_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/pkg/reader"
)

type codexReaderEnv struct {
	t         *testing.T
	tmp       string
	dbPath    string
	codexHome string
	sessDir   string
	archDir   string
}

func newCodexReaderEnv(t *testing.T) *codexReaderEnv {
	t.Helper()
	tmp, dbPath, codexHome, _, _ := isolateReaderEnv(t)
	sessDir := filepath.Join(codexHome, "sessions", "2026", "12", "23")
	archDir := filepath.Join(codexHome, "archived_sessions")
	for _, dir := range []string{sessDir, archDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return &codexReaderEnv{t: t, tmp: tmp, dbPath: dbPath, codexHome: codexHome, sessDir: sessDir, archDir: archDir}
}

func (e *codexReaderEnv) writeFile(path, content string) string {
	e.t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		e.t.Fatalf("write %s: %v", path, err)
	}
	return path
}

func (e *codexReaderEnv) writeRollout(name, content string) string {
	e.t.Helper()
	return e.writeFile(filepath.Join(e.sessDir, name), content)
}

func (e *codexReaderEnv) writeArchived(name, content string) string {
	e.t.Helper()
	return e.writeFile(filepath.Join(e.archDir, name), content)
}

func (e *codexReaderEnv) withStore(fn func(st *store.Store)) {
	e.t.Helper()
	st, err := store.Open(context.Background(), e.dbPath)
	if err != nil {
		e.t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	fn(st)
}

func (e *codexReaderEnv) seedLegacy(st *store.Store, uri, fp string, cursor, ts int64, events ...*store.TranscriptEvent) {
	e.t.Helper()
	ctx := context.Background()
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: uri, Driver: "codex", Ownership: "observed", Status: "stopped", UpdatedAt: ts,
	}); err != nil {
		e.t.Fatal(err)
	}
	if len(events) > 0 {
		if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
			e.t.Fatal(err)
		}
	}
	if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID: "codex:jsonl:" + fp, Driver: "codex", SessionURI: uri,
		SourceKind: "jsonl", Locator: fp, CursorToken: fmt.Sprintf("%d", cursor), MtimeMs: ts,
	}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *codexReaderEnv) reader() *reader.Reader {
	return reader.New(reader.Config{DBPath: e.dbPath})
}

func (e *codexReaderEnv) holdSyncLock() func() {
	e.t.Helper()
	lock, ok := indexer.TryAcquireSyncLock(filepath.Dir(e.dbPath))
	if !ok {
		e.t.Fatalf("failed to acquire sync lock")
	}
	return lock.Release
}

func seedRawSQLiteDB(t *testing.T, dbPath string, versionID int, sourcesDDL string, extraDDL []string, uri, rawFile string, rawOffset, rawLen int64, ts int64) {
	t.Helper()
	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer sqldb.Close()
	ddls := []string{
		`CREATE TABLE goose_db_version (id INTEGER PRIMARY KEY AUTOINCREMENT, version_id INTEGER NOT NULL, is_applied INTEGER NOT NULL, tstamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP);`,
		fmt.Sprintf(`INSERT INTO goose_db_version (version_id, is_applied) VALUES (0, 1), (1, 1), (%d, 1);`, versionID),
		`CREATE TABLE sessions (session_uri TEXT PRIMARY KEY, driver TEXT NOT NULL, path TEXT, ownership TEXT NOT NULL, cwd TEXT, git_repo TEXT, git_branch TEXT, pid INTEGER, proc_start_ms INTEGER, socket_path TEXT, substrate_ref TEXT, status TEXT NOT NULL, blocked_kind TEXT, capabilities_json TEXT NOT NULL DEFAULT '{}', updated_at INTEGER NOT NULL);`,
		sourcesDDL,
		`CREATE TABLE transcript_events (id INTEGER PRIMARY KEY AUTOINCREMENT, session_uri TEXT NOT NULL, turn_id TEXT, seq INTEGER NOT NULL, role TEXT NOT NULL, kind TEXT NOT NULL, tool_name TEXT, files_touched TEXT, text_snippet TEXT, raw_file TEXT NOT NULL, raw_offset INTEGER NOT NULL, raw_len INTEGER NOT NULL, created_at INTEGER NOT NULL);`,
		`CREATE VIRTUAL TABLE transcript_fts USING fts5(text_snippet, tool_name, files_touched, content='transcript_events', content_rowid='id');`,
	}
	for _, ddl := range append(ddls, extraDDL...) {
		if _, err := sqldb.Exec(ddl); err != nil {
			t.Fatalf("init ddl: %v", err)
		}
	}
	if _, err := sqldb.Exec(`INSERT INTO sessions (session_uri, driver, ownership, status, capabilities_json, updated_at) VALUES (?, 'codex', 'observed', 'stopped', '{}', 1000)`, uri); err != nil {
		t.Fatal(err)
	}
	if _, err := sqldb.Exec(`INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at) VALUES (?, 'ctc_read_1', 1, 'assistant', 'tool_call', 'exec', '', 'exec', ?, ?, ?, ?)`,
		uri, rawFile, rawOffset, rawLen, ts); err != nil {
		t.Fatal(err)
	}
}

func TestReaderCodexLegacyDirectReadAndV4ROCompat(t *testing.T) {
	ctx := context.Background()
	env := newCodexReaderEnv(t)

	codexID := "codex-legacy-read-1"
	codexURI := "lap://codex/" + codexID
	longPayload := "LONG_PREFIX_" + strings.Repeat("中文A", 1600) + "_LONG_SUFFIX_4097"
	l1 := fmt.Sprintf(`{"timestamp":"2026-12-23T06:00:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/demo"}}`, codexID)
	l2 := `{"timestamp":"2026-12-23T06:00:01Z","type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_read_1","call_id":"call_read_1","name":"exec","input":"git status --short # LEGACY_CMD_FINDME"}}`
	l3 := fmt.Sprintf(`{"timestamp":"2026-12-23T06:00:02Z","type":"response_item","payload":{"type":"custom_tool_call_output","id":"ctco_read_1","call_id":"call_read_1","output":[{"type":"input_text","text":%q},{"type":"input_image","image_url":"data:image/png;base64,IGNORED"}]}}`, longPayload)
	raw := strings.Join([]string{l1, l2, l3}, "\n") + "\n"
	codexFile := env.writeRollout("rollout-2026-12-23T06-00-00-"+codexID+".jsonl", raw)

	off2, off3 := int64(len(l1)+1), int64(len(l1)+1+len(l2)+1)
	ts2 := time.Date(2026, 12, 23, 6, 0, 1, 0, time.UTC).UnixMilli()
	ts3 := time.Date(2026, 12, 23, 6, 0, 2, 0, time.UTC).UnixMilli()
	env.withStore(func(st *store.Store) {
		env.seedLegacy(st, codexURI, codexFile, int64(len(raw)), ts3,
			&store.TranscriptEvent{SessionURI: codexURI, TurnID: "ctc_read_1", Seq: 1, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec", RawFile: codexFile, RawOffset: off2, RawLen: int64(len(l2)), CreatedAt: ts2},
			&store.TranscriptEvent{SessionURI: codexURI, TurnID: "ctco_read_1", Seq: 2, Role: "tool", Kind: "tool_result", RawFile: codexFile, RawOffset: off3, RawLen: int64(len(l3)), CreatedAt: ts3},
		)
	})

	rdr := env.reader()

	// 1. Direct Read on un-upgraded v8 DB WITHOUT Search hydrates full untruncated input & output.
	readResp, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: codexURI, FromSeq: 1, Limit: 5, MaxChars: 32_000})
	if err != nil || readResp.DBMode != "rw_indexed" || len(readResp.Events) != 2 || !strings.Contains(readResp.Events[0].Text, "LEGACY_CMD_FINDME") || readResp.Events[1].Text != longPayload {
		t.Fatalf("direct Read on legacy v8 DB failed: resp=%+v err=%v", readResp, err)
	}

	// 2. Search under sync.lock recalls via bounded Codex disk_fallback.
	release := env.holdSyncLock()
	lockedSearch, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "LEGACY_CMD_FINDME", Providers: []string{"codex"}, Limit: 5})
	release()
	if err != nil || len(lockedSearch.Hits) != 1 || lockedSearch.Hits[0].SessionURI != codexURI || lockedSearch.Hits[0].MatchedVia != "disk_fallback" || !slices.Contains(lockedSearch.PartialReasons, "disk_fallback") {
		t.Fatalf("Search under sync.lock mismatch: resp=%+v err=%v", lockedSearch, err)
	}

	// 3. Normal Search upgrades in-place and recalls via clean FTS5.
	if ftsSearch, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "LEGACY_CMD_FINDME", Providers: []string{"codex"}, Limit: 5}); err != nil || len(ftsSearch.Hits) != 1 || ftsSearch.Hits[0].MatchedVia != "fts" || ftsSearch.Partial {
		t.Fatalf("FTS Search after upgrade failed: resp=%+v err=%v", ftsSearch, err)
	}

	// 4. v4 ro_compat DB direct Read works without modifying DB; deleting file fails closed with ErrSourceChanged.
	v4DBPath := filepath.Join(t.TempDir(), "v4-state.db")
	seedRawSQLiteDB(t, v4DBPath, 4,
		`CREATE TABLE transcript_sources (source_id TEXT PRIMARY KEY, driver TEXT NOT NULL, session_uri TEXT NOT NULL, source_kind TEXT NOT NULL, locator TEXT NOT NULL, cursor_token TEXT NOT NULL DEFAULT '0', mtime_ms INTEGER NOT NULL DEFAULT 0);`,
		nil, codexURI, codexFile, off2, int64(len(l2)), ts2,
	)
	v4Rdr := reader.New(reader.Config{DBPath: v4DBPath})
	if v4Read, err := v4Rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: codexURI, FromSeq: 1, Limit: 5, MaxChars: 32_000}); err != nil || v4Read.DBMode != "ro_compat" || len(v4Read.Events) != 2 || !strings.Contains(v4Read.Events[0].Text, "LEGACY_CMD_FINDME") || v4Read.Events[1].Text != longPayload {
		t.Fatalf("v4 ro_compat Read failed: resp=%+v err=%v", v4Read, err)
	}
	if err := os.Remove(codexFile); err != nil {
		t.Fatal(err)
	}
	_, err = v4Rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: codexURI, FromSeq: 1, Limit: 5})
	var rErr *reader.Error
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrSourceChanged {
		t.Fatalf("expected ErrSourceChanged after delete, got %v", err)
	}
}

func TestReaderSearchFallbackDoesNotBypassUpgradedStrictVerification(t *testing.T) {
	ctx := context.Background()
	env := newCodexReaderEnv(t)

	// Source A: pure-image tool_result upgraded under v2, then equal-length tampered on disk.
	idA := "codex-dual-a"
	a1 := fmt.Sprintf(`{"timestamp":"2026-12-23T06:00:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/a"}}`, idA)
	a2Orig := `{"timestamp":"2026-12-23T06:00:01Z","type":"response_item","payload":{"type":"function_call_output","id":"fco_a1","call_id":"call_a1","output":[{"type":"input_image","image_url":"data:image/png;base64,AAAA"}]}}`
	a2Tamp := `{"timestamp":"2026-12-23T06:00:01Z","type":"response_item","payload":{"type":"function_call_output","id":"fco_a1","call_id":"call_a1","output":[{"type":"input_text","text":"TAMPERED_SOURCE_A_SECRET_XYZ1234"}]}}`
	if len(a2Orig) != len(a2Tamp) {
		t.Fatalf("fixture length mismatch: %d vs %d", len(a2Orig), len(a2Tamp))
	}
	fileA := env.writeRollout("rollout-2026-12-23T06-00-00-"+idA+".jsonl", a1+"\n"+a2Orig+"\n")

	// Source B: un-upgraded v1 session.
	idB, uriB := "codex-dual-b", "lap://codex/codex-dual-b"
	b1 := fmt.Sprintf(`{"timestamp":"2026-12-23T06:01:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/b"}}`, idB)
	b2 := `{"timestamp":"2026-12-23T06:01:01Z","type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_b1","call_id":"call_b1","name":"exec","input":"echo LEGIT_SOURCE_B_TOKEN"}}`
	rawB := b1 + "\n" + b2 + "\n"
	fileB := env.writeRollout("rollout-2026-12-23T06-01-00-"+idB+".jsonl", rawB)
	tsB := time.Date(2026, 12, 23, 6, 1, 1, 0, time.UTC).UnixMilli()

	env.withStore(func(st *store.Store) {
		if _, err := indexer.SyncAll(ctx, st, indexer.SyncOptions{Drivers: []string{"codex"}}); err != nil {
			t.Fatal(err)
		}
		env.writeFile(fileA, a1+"\n"+a2Tamp+"\n")
		// Reset B back to un-upgraded legacy v1 state so B remains pending.
		_ = st.PurgeSessionTranscriptEventsByRawSubstr(ctx, uriB, filepath.Base(fileB))
		env.seedLegacy(st, uriB, fileB, int64(len(rawB)), tsB, &store.TranscriptEvent{
			SessionURI: uriB, TurnID: "ctc_b1", Seq: 1, Role: "assistant", Kind: "tool_call",
			ToolName: "exec", TextSnippet: "exec", RawFile: fileB, RawOffset: int64(len(b1) + 1), RawLen: int64(len(b2)), CreatedAt: tsB,
		})
	})

	defer env.holdSyncLock()()
	rdr := env.reader()

	// Tampered Source A MUST NOT leak (neither same ID nor swapped session_meta.id).
	if resp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "TAMPERED_SOURCE_A_SECRET_XYZ1234", Providers: []string{"codex"}, Limit: 5}); err != nil || len(resp.Hits) != 0 {
		t.Fatalf("disk_fallback bypassed strict check on upgraded Source A: hits=%+v err=%v", resp.Hits, err)
	}
	env.writeFile(fileA, strings.Replace(a1, idA, "codex-dual-x", 1)+"\n"+a2Tamp+"\n")
	if resp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "TAMPERED_SOURCE_A_SECRET_XYZ1234", Providers: []string{"codex"}, Limit: 5}); err != nil || len(resp.Hits) != 0 {
		t.Fatalf("disk_fallback bypassed strict check after session_meta.id swap: hits=%+v err=%v", resp.Hits, err)
	}

	// Un-upgraded Source B MUST still be recalled via disk_fallback.
	if resp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "LEGIT_SOURCE_B_TOKEN", Providers: []string{"codex"}, Limit: 5}); err != nil || len(resp.Hits) != 1 || resp.Hits[0].SessionURI != uriB || resp.Hits[0].MatchedVia != "disk_fallback" {
		t.Fatalf("expected Source B via disk_fallback, got %+v err=%v", resp, err)
	}
}

func TestReaderLegacySearchReverifiesQueryAndPreservesSessionQuota(t *testing.T) {
	ctx := context.Background()
	env := newCodexReaderEnv(t)

	id, uri := "codex-legacy-quota-1", "lap://codex/codex-legacy-quota-1"
	l1 := fmt.Sprintf(`{"timestamp":"2026-12-23T06:05:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/q"}}`, id)
	l2 := `{"timestamp":"2026-12-23T06:05:01Z","type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_q1","call_id":"call_q1","name":"exec","input":"echo hello_from_input_one","arguments":"{\"cmd\":\"stale_arg\"}"}}`
	l3 := `{"timestamp":"2026-12-23T06:05:02Z","type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_q2","call_id":"call_q2","name":"exec","input":"echo hello_from_input_two","arguments":"{\"cmd\":\"stale_arg\"}"}}`
	msg3 := "long filler preamble with extra words so bm25 ranks after short tool calls before mentioning stale_arg and other_token in event three"
	l4 := fmt.Sprintf(`{"timestamp":"2026-12-23T06:05:03Z","type":"response_item","payload":{"type":"message","id":"msg_q3","role":"assistant","content":[{"type":"output_text","text":%q}]}}`, msg3)
	raw := strings.Join([]string{l1, l2, l3, l4}, "\n") + "\n"
	fp := env.writeRollout("rollout-2026-12-23T06-05-00-"+id+".jsonl", raw)

	off2 := int64(len(l1) + 1)
	off3 := off2 + int64(len(l2)+1)
	off4 := off3 + int64(len(l3)+1)
	ts := time.Date(2026, 12, 23, 6, 5, 1, 0, time.UTC).UnixMilli()
	env.withStore(func(st *store.Store) {
		env.seedLegacy(st, uri, fp, int64(len(raw)), ts+2000,
			&store.TranscriptEvent{SessionURI: uri, TurnID: "ctc_q1", Seq: 1, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: `exec {"cmd":"stale_arg"}`, RawFile: fp, RawOffset: off2, RawLen: int64(len(l2)), CreatedAt: ts},
			&store.TranscriptEvent{SessionURI: uri, TurnID: "ctc_q2", Seq: 2, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: `exec {"cmd":"stale_arg"}`, RawFile: fp, RawOffset: off3, RawLen: int64(len(l3)), CreatedAt: ts + 1000},
			&store.TranscriptEvent{SessionURI: uri, TurnID: "msg_q3", Seq: 3, Role: "assistant", Kind: "message", TextSnippet: msg3, RawFile: fp, RawOffset: off4, RawLen: int64(len(l4)), CreatedAt: ts + 2000},
		)
	})

	defer env.holdSyncLock()()
	rdr := env.reader()

	if resp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "stale_arg", Providers: []string{"codex"}, Limit: 5, MaxHitsPerSession: 1}); err != nil || len(resp.Hits) != 1 || resp.Hits[0].Seq != 3 || !strings.Contains(resp.Hits[0].Snippet, "in event three") {
		t.Fatalf("expected refilled seq=3 hit past 2 rejected legacy hits, got %+v err=%v", resp, err)
	}
	if resp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "stale_arg OR nonexistent_other_token", Providers: []string{"codex"}, Limit: 5, MaxHitsPerSession: 1}); err != nil || len(resp.Hits) != 1 || resp.Hits[0].Seq != 3 {
		t.Fatalf("expected FTS5 OR refill to recover seq=3 hit, got %+v err=%v", resp, err)
	}
	if resp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "exec OR apply_patch", Providers: []string{"codex"}, Limit: 5, MaxHitsPerSession: 1}); err != nil || len(resp.Hits) != 1 || !strings.Contains(resp.Hits[0].Snippet, "hello_from_input_") {
		t.Fatalf("expected FTS5 OR query to match hydrated legacy exec event, got %+v err=%v", resp, err)
	}
}

func TestReaderSnapshotConsistencyAndWatermarkErrorFailClosed(t *testing.T) {
	ctx := context.Background()
	env := newCodexReaderEnv(t)

	id, uri := "codex-snapshot-failclosed-1", "lap://codex/codex-snapshot-failclosed-1"
	l1 := fmt.Sprintf(`{"timestamp":"2026-12-23T06:10:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/s"}}`, id)
	l2 := `{"timestamp":"2026-12-23T06:10:01Z","type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_s1","call_id":"call_s1","name":"exec","input":"echo SNAPSHOT_CONSISTENT_CMD"}}`
	raw := l1 + "\n" + l2 + "\n"
	fp := env.writeRollout("rollout-2026-12-23T06-10-00-"+id+".jsonl", raw)
	off2 := int64(len(l1) + 1)
	ts2 := time.Date(2026, 12, 23, 6, 10, 1, 0, time.UTC).UnixMilli()

	env.withStore(func(st *store.Store) {
		env.seedLegacy(st, uri, fp, int64(len(raw)), ts2, &store.TranscriptEvent{
			SessionURI: uri, TurnID: "ctc_s1", Seq: 1, Role: "assistant", Kind: "tool_call",
			ToolName: "exec", TextSnippet: "exec", RawFile: fp, RawOffset: off2, RawLen: int64(len(l2)), CreatedAt: ts2,
		})
		if snapBefore, err := st.ListTranscriptEventsPageSnapshot(ctx, uri, "codex", 1, 5); err != nil || len(snapBefore.Events) != 1 || snapBefore.Events[0].TextSnippet != "exec" || snapBefore.CodexUpgradeOffsets[fp] != nil {
			t.Fatalf("unexpected pre-upgrade snapshot: %+v err=%v", snapBefore, err)
		}
		if _, err := indexer.SyncAll(ctx, st, indexer.SyncOptions{Drivers: []string{"codex"}}); err != nil {
			t.Fatal(err)
		}
		if snapAfter, err := st.ListTranscriptEventsPageSnapshot(ctx, uri, "codex", 1, 5); err != nil || len(snapAfter.Events) != 1 || snapAfter.Events[0].TextSnippet != "exec echo SNAPSHOT_CONSISTENT_CMD" || snapAfter.CodexUpgradeOffsets[fp] == nil || *snapAfter.CodexUpgradeOffsets[fp] != int64(len(raw)) {
			t.Fatalf("unexpected post-upgrade snapshot: %+v err=%v", snapAfter, err)
		}
	})

	// Corrupt transcript_sources schema in v8 DB -> Read and Search MUST fail closed.
	brokenDB := filepath.Join(t.TempDir(), "broken-sources.db")
	seedRawSQLiteDB(t, brokenDB, 8,
		`CREATE TABLE transcript_sources (broken_only_col TEXT);`,
		[]string{`CREATE TRIGGER transcript_events_ai AFTER INSERT ON transcript_events BEGIN INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched) VALUES (new.id, new.text_snippet, new.tool_name, new.files_touched); END;`},
		uri, fp, off2, int64(len(l2)), ts2,
	)
	brokenRdr := reader.New(reader.Config{DBPath: brokenDB})
	if _, err := brokenRdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: uri, FromSeq: 1, Limit: 5}); err == nil {
		t.Fatalf("expected Read to fail closed when transcript_sources query errors")
	}
	brokenLock, ok := indexer.TryAcquireSyncLock(filepath.Dir(brokenDB))
	if !ok {
		t.Fatalf("acquire broken sync lock")
	}
	defer brokenLock.Release()
	if resp, err := brokenRdr.Search(ctx, reader.SearchRequest{V: 1, Query: "exec", Providers: []string{"codex"}, Limit: 5}); err != nil || len(resp.Hits) != 0 {
		t.Fatalf("watermark lookup failure must keep strict v2 check and reject legacy exec hit: hits=%+v err=%v", resp.Hits, err)
	}
}

func TestReaderConcurrentReadDuringInPlaceUpgrade(t *testing.T) {
	ctx := context.Background()
	env := newCodexReaderEnv(t)

	id, uri := "codex-concurrent-interleave-1", "lap://codex/codex-concurrent-interleave-1"
	fp := filepath.Join(env.sessDir, "rollout-2026-12-23T06-20-00-"+id+".jsonl")
	var raw strings.Builder
	raw.WriteString(fmt.Sprintf(`{"timestamp":"2026-12-23T06:20:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/c"}}`, id) + "\n")
	var seed []*store.TranscriptEvent
	for i := 0; i < 40; i++ {
		ts := time.Date(2026, 12, 23, 6, 20, 1+i, 0, time.UTC)
		callLine := fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_c_%02d","call_id":"call_c_%02d","name":"exec","input":"echo CONC_%02d"}}`, ts.Format(time.RFC3339), i, i, i)
		off := int64(raw.Len())
		raw.WriteString(callLine + "\n")
		seed = append(seed, &store.TranscriptEvent{
			SessionURI: uri, TurnID: fmt.Sprintf("ctc_c_%02d", i), Seq: i + 1, Role: "assistant", Kind: "tool_call",
			ToolName: "exec", TextSnippet: "exec", RawFile: fp, RawOffset: off, RawLen: int64(len(callLine)), CreatedAt: ts.UnixMilli(),
		})
	}
	env.writeFile(fp, raw.String())

	st, err := store.Open(ctx, env.dbPath)
	if err != nil {
		t.Fatal(err)
	}
	env.seedLegacy(st, uri, fp, int64(raw.Len()), time.Now().UnixMilli(), seed...)

	rdr := env.reader()
	stop := make(chan struct{})
	errCh := make(chan error, 2)
	for range 2 {
		go func() {
			for {
				select {
				case <-stop:
					errCh <- nil
					return
				default:
					resp, rErr := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: uri, FromSeq: 1, Limit: 20})
					if rErr != nil {
						errCh <- rErr
						return
					}
					if len(resp.Events) != 20 || resp.Events[0].Text != "exec echo CONC_00" {
						errCh <- fmt.Errorf("unexpected concurrent Read payload: len=%d first=%q", len(resp.Events), resp.Events[0].Text)
						return
					}
				}
			}
		}()
	}

	if _, err := indexer.SyncAll(ctx, st, indexer.SyncOptions{Drivers: []string{"codex"}}); err != nil {
		close(stop)
		_ = st.Close()
		t.Fatal(err)
	}
	close(stop)
	_ = st.Close()
	for range 2 {
		if rErr := <-errCh; rErr != nil {
			t.Fatalf("concurrent Read failed during in-place upgrade: %v", rErr)
		}
	}
}

func TestReaderLiveSyncDoesNotRebindSourceOrBypassFallback(t *testing.T) {
	ctx := context.Background()
	env := newCodexReaderEnv(t)

	idA, uriA := "codex-rebind-a", "lap://codex/codex-rebind-a"
	a1 := fmt.Sprintf(`{"timestamp":"2026-12-23T06:00:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/a"}}`, idA)
	a2Orig := `{"timestamp":"2026-12-23T06:00:01Z","type":"response_item","payload":{"type":"function_call_output","id":"fco_ra1","call_id":"call_ra1","output":[{"type":"input_image","image_url":"data:image/png;base64,AAAA"}]}}`
	a2Tamp := `{"timestamp":"2026-12-23T06:00:01Z","type":"response_item","payload":{"type":"function_call_output","id":"fco_ra1","call_id":"call_ra1","output":[{"type":"input_text","text":"SYNC_REBIND_BYPASS_SECRET_123456"}]}}`
	if len(a2Orig) != len(a2Tamp) {
		t.Fatalf("fixture length mismatch")
	}
	fileA := env.writeRollout("rollout-2026-12-23T06-00-00-"+idA+".jsonl", a1+"\n"+a2Orig+"\n")

	idB, uriB := "codex-rebind-b", "lap://codex/codex-rebind-b"
	b1 := fmt.Sprintf(`{"timestamp":"2026-12-23T06:05:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/b"}}`, idB)
	b2 := `{"timestamp":"2026-12-23T06:05:01Z","type":"response_item","payload":{"type":"message","id":"msg_rb1","role":"assistant","content":[{"type":"output_text","text":"canonical session B message"}]}}`
	fileB := env.writeRollout("rollout-2026-12-23T06-05-00-"+idB+".jsonl", b1+"\n"+b2+"\n")

	env.withStore(func(st *store.Store) {
		if _, err := indexer.SyncAll(ctx, st, indexer.SyncOptions{Drivers: []string{"codex"}}); err != nil {
			t.Fatal(err)
		}
		// Seed a truncated stale source so codexUpgradePending stays true and triggers disk_fallback.
		pendingID := "codex-truncated-pending-rebind"
		pendingPath := env.writeRollout("rollout-2026-12-23T06-04-00-"+pendingID+".jsonl", fmt.Sprintf(`{"type":"session_meta","payload":{"id":%q}}`, pendingID)+"\n")
		if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID: "codex:jsonl:" + pendingPath, Driver: "codex", SessionURI: "lap://codex/" + pendingID,
			SourceKind: "jsonl", Locator: pendingPath, CursorToken: "9999", MtimeMs: time.Now().UnixMilli(),
		}); err != nil {
			t.Fatal(err)
		}
	})

	// Rewrite fileA line 1 to idB, tamper pure-image line equal-length, and append trailing session_meta=idB.
	trailingMeta := fmt.Sprintf(`{"timestamp":"2026-12-23T06:06:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/b"}}`, idB)
	env.writeFile(fileA, strings.Replace(a1, idA, idB, 1)+"\n"+a2Tamp+"\n"+trailingMeta+"\n")
	future := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(fileB, future, future)

	// Live Search (WITHOUT sync.lock) must execute disk_fallback without leaking tampered fileA.
	resp, err := env.reader().Search(ctx, reader.SearchRequest{V: 1, Query: "SYNC_REBIND_BYPASS_SECRET_123456", Providers: []string{"codex"}, Limit: 5})
	if err != nil || len(resp.Hits) != 0 || !slices.Contains(resp.PartialReasons, "disk_fallback") {
		t.Fatalf("live sync + disk_fallback mismatch: resp=%+v err=%v", resp, err)
	}

	// Verify fileA stayed bound to uriA, and defense-in-depth CheckCodexSourceForFallback detects marker conflict.
	env.withStore(func(st *store.Store) {
		srcA, err := st.GetTranscriptSource(ctx, "codex:jsonl:"+fileA)
		if err != nil || srcA.SessionURI != uriA {
			t.Fatalf("fileA must stay bound to %s, got %+v err=%v", uriA, srcA, err)
		}
		if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID: "codex:jsonl:" + fileA, Driver: "codex", SessionURI: uriB,
			SourceKind: "jsonl", Locator: fileA, CursorToken: srcA.CursorToken, MtimeMs: srcA.MtimeMs,
		}); err != nil {
			t.Fatal(err)
		}
		if chk, err := st.CheckCodexSourceForFallback(ctx, uriB, fileA); err != nil || !chk.SessionConflict {
			t.Fatalf("expected SessionConflict=true on main vs marker disagreement, got %+v err=%v", chk, err)
		}
	})
}

func TestReaderMultiSessionRefillDoesNotStarveOnLimitOne(t *testing.T) {
	ctx := context.Background()
	env := newCodexReaderEnv(t)

	baseTime := time.Date(2026, 12, 23, 7, 10, 0, 0, time.UTC)
	idB, uriB := "codex-refill-target-17", "lap://codex/codex-refill-target-17"

	env.withStore(func(st *store.Store) {
		// Sessions 0..15: 16 higher-ranked sessions with 2 v1-only false positives each.
		for s := 0; s < 16; s++ {
			id := fmt.Sprintf("codex-refill-empty-%02d", s)
			uri := "lap://codex/" + id
			meta := fmt.Sprintf(`{"timestamp":"2026-12-23T07:00:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/e"}}`, id)
			t1, t2 := baseTime.Add(-time.Duration(s*2)*time.Second), baseTime.Add(-time.Duration(s*2+1)*time.Second)
			l1 := fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_e_%02d_1","call_id":"call_e_%02d_1","name":"exec","input":"echo unrelated_e_%02d_1","arguments":"{\"cmd\":\"stale_arg\"}"}}`, t1.Format(time.RFC3339), s, s, s)
			l2 := fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_e_%02d_2","call_id":"call_e_%02d_2","name":"exec","input":"echo unrelated_e_%02d_2","arguments":"{\"cmd\":\"stale_arg\"}"}}`, t2.Format(time.RFC3339), s, s, s)
			raw := strings.Join([]string{meta, l1, l2}, "\n") + "\n"
			fp := env.writeRollout("rollout-2026-12-23T07-00-00-"+id+".jsonl", raw)
			off1 := int64(len(meta) + 1)
			env.seedLegacy(st, uri, fp, int64(len(raw)), t1.UnixMilli(),
				&store.TranscriptEvent{SessionURI: uri, TurnID: fmt.Sprintf("ctc_e_%02d_1", s), Seq: 1, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: `exec {"cmd":"stale_arg"}`, RawFile: fp, RawOffset: off1, RawLen: int64(len(l1)), CreatedAt: t1.UnixMilli()},
				&store.TranscriptEvent{SessionURI: uri, TurnID: fmt.Sprintf("ctc_e_%02d_2", s), Seq: 2, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: `exec {"cmd":"stale_arg"}`, RawFile: fp, RawOffset: off1 + int64(len(l1)+1), RawLen: int64(len(l2)), CreatedAt: t2.UnixMilli()},
			)
		}
		// Session 17: 2 false positives + 3rd row genuinely matching stale_arg.
		bMeta := fmt.Sprintf(`{"timestamp":"2026-12-23T07:00:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/b"}}`, idB)
		tsB1, tsB2, tsB3 := baseTime.Add(-40*time.Second), baseTime.Add(-41*time.Second), baseTime.Add(-42*time.Second)
		b1 := fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_mb1","call_id":"call_mb1","name":"exec","input":"echo unrelated_b1","arguments":"{\"cmd\":\"stale_arg\"}"}}`, tsB1.Format(time.RFC3339))
		b2 := fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_mb2","call_id":"call_mb2","name":"exec","input":"echo unrelated_b2","arguments":"{\"cmd\":\"stale_arg\"}"}}`, tsB2.Format(time.RFC3339))
		msgB3 := "longer message ranked after tool calls containing genuine stale_arg match in session 17 B3"
		b3 := fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","id":"msg_mb3","role":"assistant","content":[{"type":"output_text","text":%q}]}}`, tsB3.Format(time.RFC3339), msgB3)
		rawB := strings.Join([]string{bMeta, b1, b2, b3}, "\n") + "\n"
		fileB := env.writeRollout("rollout-2026-12-23T07-00-00-"+idB+".jsonl", rawB)
		offB1 := int64(len(bMeta) + 1)
		offB2 := offB1 + int64(len(b1)+1)
		env.seedLegacy(st, uriB, fileB, int64(len(rawB)), tsB1.UnixMilli(),
			&store.TranscriptEvent{SessionURI: uriB, TurnID: "ctc_mb1", Seq: 1, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: `exec {"cmd":"stale_arg"}`, RawFile: fileB, RawOffset: offB1, RawLen: int64(len(b1)), CreatedAt: tsB1.UnixMilli()},
			&store.TranscriptEvent{SessionURI: uriB, TurnID: "ctc_mb2", Seq: 2, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: `exec {"cmd":"stale_arg"}`, RawFile: fileB, RawOffset: offB2, RawLen: int64(len(b2)), CreatedAt: tsB2.UnixMilli()},
			&store.TranscriptEvent{SessionURI: uriB, TurnID: "msg_mb3", Seq: 3, Role: "assistant", Kind: "message", TextSnippet: msgB3, RawFile: fileB, RawOffset: offB2 + int64(len(b2)+1), RawLen: int64(len(b3)), CreatedAt: tsB3.UnixMilli()},
		)
	})

	defer env.holdSyncLock()()
	if resp, err := env.reader().Search(ctx, reader.SearchRequest{V: 1, Query: "stale_arg OR nonexistent_other_token", Providers: []string{"codex"}, Limit: 1, MaxHitsPerSession: 1}); err != nil || len(resp.Hits) != 1 || resp.Hits[0].SessionURI != uriB || resp.Hits[0].Seq != 3 || !strings.Contains(resp.Hits[0].Snippet, "session 17 B3") {
		t.Fatalf("expected refill past 16 sessions to recover session 17 B3, got %+v err=%v", resp, err)
	}
}

func TestReaderSearchClearsPendingForVanishedCodexSources(t *testing.T) {
	ctx := context.Background()
	env := newCodexReaderEnv(t)

	liveID, liveURI := "codex-live-clean-1", "lap://codex/codex-live-clean-1"
	l1 := fmt.Sprintf(`{"timestamp":"2026-12-23T10:00:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo"}}`, liveID)
	l2 := `{"timestamp":"2026-12-23T10:00:01Z","type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_v1","name":"exec","input":"echo CLEAN_SEARCH_VANISHED_OK"}}`
	env.writeRollout("rollout-2026-12-23T10-00-00-"+liveID+".jsonl", l1+"\n"+l2+"\n")

	env.withStore(func(st *store.Store) {
		if _, err := indexer.SyncAll(ctx, st, indexer.SyncOptions{Drivers: []string{"codex"}}); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 5; i++ {
			vp := filepath.Join(env.sessDir, fmt.Sprintf("rollout-2026-12-01T00-00-00-vanished-%02d.jsonl", i))
			if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
				SourceID: "codex:jsonl:" + vp, Driver: "codex", SessionURI: fmt.Sprintf("lap://codex/vanished-%02d", i),
				SourceKind: "jsonl", Locator: vp, CursorToken: "400", MtimeMs: time.Now().UnixMilli() + int64(i),
			}); err != nil {
				t.Fatal(err)
			}
		}
	})

	rdr := env.reader()
	// 1. Under sync.lock: only sync_lock_busy (no pending upgrade or disk_fallback).
	release := env.holdSyncLock()
	respRO, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "CLEAN_SEARCH_VANISHED_OK", Providers: []string{"codex"}, Limit: 5})
	release()
	if err != nil || len(respRO.Hits) != 1 || respRO.Hits[0].SessionURI != liveURI || len(respRO.PartialReasons) != 1 || respRO.PartialReasons[0] != "sync_lock_busy" {
		t.Fatalf("locked Search mismatch: resp=%+v err=%v", respRO, err)
	}

	// 2. Live Search settles with Partial=false.
	if respRW, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "CLEAN_SEARCH_VANISHED_OK", Providers: []string{"codex"}, Limit: 5}); err != nil || len(respRW.Hits) != 1 || respRW.Hits[0].SessionURI != liveURI || respRW.Partial || len(respRW.PartialReasons) != 0 {
		t.Fatalf("live Search mismatch: resp=%+v err=%v", respRW, err)
	}

	// 3. Restored vanished file with OLD mtime behind dirwatermark is immediately found under sync.lock via disk_fallback.
	restoredID := "vanished-00"
	r1 := fmt.Sprintf(`{"timestamp":"2026-12-01T00:00:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo"}}`, restoredID)
	r2 := `{"timestamp":"2026-12-01T00:00:01Z","type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_restored","name":"exec","input":"echo RESTORED_OLD_MTIME_VISIBLE_IN_SEARCH"}}`
	restoredPath := env.writeRollout("rollout-2026-12-01T00-00-00-"+restoredID+".jsonl", r1+"\n"+r2+"\n")
	oldTime := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	_ = os.Chtimes(restoredPath, oldTime, oldTime)

	defer env.holdSyncLock()()
	if resp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "RESTORED_OLD_MTIME_VISIBLE_IN_SEARCH", Providers: []string{"codex"}, Limit: 5}); err != nil || len(resp.Hits) != 1 || resp.Hits[0].SessionURI != "lap://codex/"+restoredID {
		t.Fatalf("restored vanished file missed by Search: resp=%+v err=%v", resp, err)
	}
}

func TestReaderHeaderlessLegacyCodexReadAndSearchNotStuckPending(t *testing.T) {
	ctx := context.Background()
	env := newCodexReaderEnv(t)

	id, uri := "019d2b24-hr88-7000-8000-000000000001", "lap://codex/019d2b24-hr88-7000-8000-000000000001"
	l1 := `{"timestamp":"2026-12-23T19:30:01Z","type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_hr","call_id":"call_hr","name":"exec","input":"echo HEADERLESS_LEGACY_READ_OK"}}`
	l2 := `{"timestamp":"2026-12-23T19:30:02Z","type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"call_hr","output":[{"type":"input_text","text":"HEADERLESS_LEGACY_OUTPUT_OK"}]}}`
	raw := l1 + "\n" + l2 + "\n"
	fp := env.writeRollout("rollout-2026-12-23T19-30-00-"+id+".jsonl", raw)
	ts := time.Date(2026, 12, 23, 19, 30, 1, 0, time.UTC).UnixMilli()

	env.withStore(func(st *store.Store) {
		env.seedLegacy(st, uri, fp, int64(len(raw)), ts,
			&store.TranscriptEvent{SessionURI: uri, TurnID: "ctc_hr", Seq: 1, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec", RawFile: fp, RawOffset: 0, RawLen: int64(len(l1)), CreatedAt: ts},
			&store.TranscriptEvent{SessionURI: uri, TurnID: "call_hr", Seq: 2, Role: "tool", Kind: "tool_result", RawFile: fp, RawOffset: int64(len(l1) + 1), RawLen: int64(len(l2)), CreatedAt: ts + 1000},
		)
	})

	rdr := env.reader()
	if resp, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: uri, FromSeq: 1, Limit: 10}); err != nil || len(resp.Events) != 2 || resp.Events[0].Text != "exec echo HEADERLESS_LEGACY_READ_OK" || resp.Events[1].Text != "HEADERLESS_LEGACY_OUTPUT_OK" {
		t.Fatalf("pre-upgrade Read on headerless legacy file failed: resp=%+v err=%v", resp, err)
	}
	if resp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "HEADERLESS_LEGACY_READ_OK", Providers: []string{"codex"}, Limit: 5}); err != nil || len(resp.Hits) != 1 || resp.Partial {
		t.Fatalf("Search on headerless legacy file failed: resp=%+v err=%v", resp, err)
	}
	if resp, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: uri, FromSeq: 1, Limit: 10}); err != nil || len(resp.Events) != 2 || resp.Partial {
		t.Fatalf("post-upgrade Read on headerless file failed: resp=%+v err=%v", resp, err)
	}
}

func TestReaderDuplicateCodexSessionsUpgradeAndReadAfterCanonicalRemoved(t *testing.T) {
	ctx := context.Background()
	env := newCodexReaderEnv(t)

	dupID, dupURI := "019d2b24-dr88-7000-8000-000000000001", "lap://codex/019d2b24-dr88-7000-8000-000000000001"
	d0 := fmt.Sprintf(`{"timestamp":"2026-12-23T19:50:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/dup"}}`, dupID)
	d1 := `{"timestamp":"2026-12-23T19:50:01Z","type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_dup_act","call_id":"call_dup_act","name":"exec","input":"echo ACTIVE_DUP_READ_TOKEN"}}`
	d2 := `{"timestamp":"2026-12-23T19:50:02Z","type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_dup_arch","call_id":"call_dup_arch","name":"exec","input":"echo ARCHIVED_DUP_READ_TOKEN"}}`
	activeRaw, archRaw := d0+"\n"+d1+"\n", d0+"\n"+d2+"\n"
	activePath := env.writeRollout("rollout-2026-12-23T19-50-00-"+dupID+".jsonl", activeRaw)
	archPath := env.writeArchived("rollout-2026-12-23T19-50-00-"+dupID+".jsonl", archRaw)
	oldT, newT := time.Now().Add(-10*time.Second), time.Now().Add(-2*time.Second)
	_ = os.Chtimes(archPath, oldT, oldT)
	_ = os.Chtimes(activePath, newT, newT)

	ts1 := time.Date(2026, 12, 23, 19, 50, 1, 0, time.UTC).UnixMilli()
	ts2 := time.Date(2026, 12, 23, 19, 50, 2, 0, time.UTC).UnixMilli()
	env.withStore(func(st *store.Store) {
		env.seedLegacy(st, dupURI, activePath, int64(len(activeRaw)), newT.UnixMilli(),
			&store.TranscriptEvent{SessionURI: dupURI, TurnID: "ctc_dup_act", Seq: 1, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec", RawFile: activePath, RawOffset: int64(len(d0) + 1), RawLen: int64(len(d1)), CreatedAt: ts1},
			&store.TranscriptEvent{SessionURI: dupURI, TurnID: "ctc_dup_arch", Seq: 2, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec", RawFile: archPath, RawOffset: int64(len(d0) + 1), RawLen: int64(len(d2)), CreatedAt: ts2},
		)
		if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID: "codex:jsonl:" + archPath, Driver: "codex", SessionURI: dupURI,
			SourceKind: "jsonl", Locator: archPath, CursorToken: fmt.Sprintf("%d", len(archRaw)), MtimeMs: oldT.UnixMilli(),
		}); err != nil {
			t.Fatal(err)
		}
	})

	rdr := env.reader()
	if resp, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: dupURI, FromSeq: 1, Limit: 10}); err != nil || len(resp.Events) != 2 || resp.Events[0].Text != "exec echo ACTIVE_DUP_READ_TOKEN" || resp.Events[1].Text != "exec echo ARCHIVED_DUP_READ_TOKEN" {
		t.Fatalf("pre-upgrade Read across duplicates failed: resp=%+v err=%v", resp, err)
	}
	if resp, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "ARCHIVED_DUP_READ_TOKEN", Providers: []string{"codex"}, Limit: 5}); err != nil || len(resp.Hits) != 1 || resp.Hits[0].SessionURI != dupURI || resp.Partial {
		t.Fatalf("Search on duplicate legacy session failed: resp=%+v err=%v", resp, err)
	}
	if resp, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: dupURI, FromSeq: 1, Limit: 10}); err != nil || len(resp.Events) != 2 || resp.Events[1].Text != "exec echo ARCHIVED_DUP_READ_TOKEN" || resp.Partial {
		t.Fatalf("post-upgrade Read across duplicates failed: resp=%+v err=%v", resp, err)
	}
	if err := os.Remove(activePath); err != nil {
		t.Fatal(err)
	}
	if resp, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: dupURI, FromSeq: 2, Limit: 5}); err != nil || len(resp.Events) != 1 || resp.Events[0].Text != "exec echo ARCHIVED_DUP_READ_TOKEN" {
		t.Fatalf("Read on archPath after activePath removed failed: resp=%+v err=%v", resp, err)
	}
}

func TestReaderLegacyCodexUnresolvedVsMismatchErrorRetryability(t *testing.T) {
	ctx := context.Background()
	env := newCodexReaderEnv(t)

	unresID, unresURI := "019d2b24-ur88-7000-8000-000000000001", "lap://codex/019d2b24-ur88-7000-8000-000000000001"
	l0 := fmt.Sprintf(`{"timestamp":"2026-12-23T20:20:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/ur"}}`, unresID)
	l1 := `{"timestamp":"2026-12-23T20:20:01Z","type":"response_item","payload":{"type":"custom_tool_call","id":"ctc_ur","call_id":"call_ur","name":"exec","input":"echo UNRESOLVED_SHOULD_BE_RETRYABLE"}}`
	raw := l0 + "\n" + l1 + "\n"
	unresPath := env.writeFile(filepath.Join(env.tmp, "outside-unres-"+unresID+".jsonl"), raw)
	ts := time.Date(2026, 12, 23, 20, 20, 1, 0, time.UTC).UnixMilli()

	env.withStore(func(st *store.Store) {
		env.seedLegacy(st, unresURI, unresPath, int64(len(raw)), ts, &store.TranscriptEvent{
			SessionURI: unresURI, TurnID: "ctc_ur", Seq: 1, Role: "assistant", Kind: "tool_call",
			ToolName: "exec", TextSnippet: "exec", RawFile: unresPath, RawOffset: int64(len(l0) + 1), RawLen: int64(len(l1)), CreatedAt: ts,
		})
	})

	rdr := env.reader()
	// Case 1: No canonical file under CODEX_HOME -> retryable ErrSourceUnavailable.
	_, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: unresURI, FromSeq: 1, Limit: 5})
	var rErr *reader.Error
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrSourceUnavailable || !rErr.Retryable {
		t.Fatalf("expected retryable ErrSourceUnavailable, got err=%v (%+v)", err, rErr)
	}

	// Case 2: Once canonical file exists inside CODEX_HOME -> confirmed Mismatch -> non-retryable ErrSourceChanged.
	env.writeRollout("rollout-2026-12-23T20-20-00-"+unresID+".jsonl", raw)
	_, err = rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: unresURI, FromSeq: 1, Limit: 5})
	rErr = nil
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrSourceChanged || rErr.Retryable {
		t.Fatalf("expected non-retryable ErrSourceChanged, got err=%v (%+v)", err, rErr)
	}
}

func TestReaderSearchReportsPartialOnOversizedDrainBudgetPauseAndRecovers(t *testing.T) {
	restore := indexer.SetCodexOversizedLimitsForTest(2*1024*1024, 3*1024*1024)
	defer restore()

	ctx := context.Background()
	env := newCodexReaderEnv(t)
	env.withStore(func(*store.Store) {})

	id, uri := "019d2b24-rd01-7000-8000-000000000001", "lap://codex/019d2b24-rd01-7000-8000-000000000001"
	l0 := fmt.Sprintf(`{"timestamp":"2026-12-23T14:00:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/repo/rd"}}`, id)
	c12 := fmt.Sprintf(`{"timestamp":"2026-12-23T14:00:01Z","type":"compacted","payload":{"encrypted_content":%q}}`, strings.Repeat("C", 1200*1024))
	lEnd := `{"timestamp":"2026-12-23T14:00:05Z","type":"response_item","payload":{"type":"message","id":"m_end","role":"assistant","content":[{"type":"output_text","text":"READER_RECOVERED_AFTER_DRAIN_PAUSE"}]}}`
	env.writeRollout("rollout-2026-12-23T14-00-00-"+id+".jsonl", strings.Join([]string{l0, c12, c12, c12, lEnd}, "\n")+"\n")

	rdr := env.reader()
	if resp1, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "READER_RECOVERED_AFTER_DRAIN_PAUSE", Providers: []string{"codex"}, Limit: 5}); err != nil || !resp1.Partial || !slices.Contains(resp1.PartialReasons, "sync_budget_exceeded") {
		t.Fatalf("Round 1 Search must report Partial=true + sync_budget_exceeded, got resp=%+v err=%v", resp1, err)
	}
	if resp2, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "READER_RECOVERED_AFTER_DRAIN_PAUSE", Providers: []string{"codex"}, Limit: 5}); err != nil || len(resp2.Hits) != 1 || resp2.Hits[0].SessionURI != uri || resp2.Partial {
		t.Fatalf("Round 2 Search expected 1 complete hit, got resp=%+v err=%v", resp2, err)
	}
}

func TestReaderHeaderlessCodexFileOver16LinesSyncSearchAndRead(t *testing.T) {
	ctx := context.Background()
	env := newCodexReaderEnv(t)

	id, uri := "019d2b24-nh16-7000-8000-000000000016", "lap://codex/019d2b24-nh16-7000-8000-000000000016"
	buildLines := func(prefix string, from, to int) string {
		var sb strings.Builder
		for i := from; i <= to; i++ {
			fmt.Fprintf(&sb, `{"timestamp":"2026-12-23T19:00:%02dZ","type":"response_item","payload":{"type":"message","id":"m_%s_%02d","role":"user","content":[{"type":"input_text","text":"%s_%02d_needle"}]}}`+"\n", i%60, prefix, i, prefix, i)
		}
		return sb.String()
	}

	// Phase 1: 10 lines without session_meta; Phase 2: grow to 24 lines (>16 maxHeaderSkipLines).
	part1 := buildLines("headerless_line", 1, 10)
	fp := env.writeRollout("rollout-2026-12-23T19-00-00-"+id+".jsonl", part1)
	rdr := env.reader()
	if s1, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "headerless_line_01_needle", Providers: []string{"codex"}, Limit: 5}); err != nil || len(s1.Hits) != 1 || s1.Hits[0].SessionURI != uri {
		t.Fatalf("Phase 1 Search failed: %+v err=%v", s1, err)
	}
	if r1, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: uri, FromSeq: 1, Limit: 10}); err != nil || len(r1.Events) != 10 {
		t.Fatalf("Phase 1 Read failed: %+v err=%v", r1, err)
	}

	env.writeFile(fp, part1+buildLines("headerless_line", 11, 24))
	if sOld, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "headerless_line_01_needle", Providers: []string{"codex"}, Limit: 5}); err != nil || len(sOld.Hits) != 1 || sOld.Hits[0].SessionURI != uri {
		t.Fatalf("Phase 2 Search old line 1 failed: %+v err=%v", sOld, err)
	}
	if sNew, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "headerless_line_24_needle", Providers: []string{"codex"}, Limit: 5}); err != nil || len(sNew.Hits) != 1 || sNew.Hits[0].SessionURI != uri || sNew.Hits[0].Seq != 24 {
		t.Fatalf("Phase 2 Search new line 24 failed: %+v err=%v", sNew, err)
	}
	if rAll, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: uri, FromSeq: 1, Limit: 30}); err != nil || len(rAll.Events) != 24 {
		t.Fatalf("Phase 2 Read failed: %+v err=%v", rAll, err)
	}

	// Phase 3: >16-line headerless file with leading >1 MiB compacted line.
	idC, uriC := "019d2b24-nhc6-7000-8000-000000000017", "lap://codex/019d2b24-nhc6-7000-8000-000000000017"
	bigComp := fmt.Sprintf(`{"timestamp":"2026-12-23T19:05:00Z","type":"compacted","payload":{"encrypted_content":%q}}`, strings.Repeat("K", 1100*1024))
	env.writeRollout("rollout-2026-12-23T19-05-00-"+idC+".jsonl", bigComp+"\n"+buildLines("headerless_compacted_line", 1, 20))
	if sC, err := rdr.Search(ctx, reader.SearchRequest{V: 1, Query: "headerless_compacted_line_20_needle", Providers: []string{"codex"}, Limit: 5}); err != nil || len(sC.Hits) != 1 || sC.Hits[0].SessionURI != uriC || sC.Hits[0].Seq != 20 {
		t.Fatalf("Phase 3 Search failed: %+v err=%v", sC, err)
	}
	if rC, err := rdr.Read(ctx, reader.ReadRequest{V: 1, SessionURI: uriC, FromSeq: 1, Limit: 25}); err != nil || len(rC.Events) != 20 {
		t.Fatalf("Phase 3 Read failed: %+v err=%v", rC, err)
	}
}
