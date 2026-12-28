package indexer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

type codexTestEnv struct {
	t         testing.TB
	tmp       string
	codexHome string
	sessDir   string
	archDir   string
	dbPath    string
}

func newCodexTestEnv(t testing.TB) *codexTestEnv {
	t.Helper()
	tmp := t.TempDir()
	codexHome := filepath.Join(tmp, "codex")
	sessDir := filepath.Join(codexHome, "sessions", "2026", "12", "23")
	archDir := filepath.Join(codexHome, "archived_sessions")
	for _, dir := range []string{sessDir, archDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("HOME", tmp)
	return &codexTestEnv{
		t:         t,
		tmp:       tmp,
		codexHome: codexHome,
		sessDir:   sessDir,
		archDir:   archDir,
		dbPath:    filepath.Join(tmp, "state.db"),
	}
}

func (e *codexTestEnv) openStore() *store.Store {
	e.t.Helper()
	st, err := store.Open(context.Background(), e.dbPath)
	if err != nil {
		e.t.Fatalf("store.Open: %v", err)
	}
	e.t.Cleanup(func() { _ = st.Close() })
	return st
}

func (e *codexTestEnv) writeFile(path, content string) string {
	e.t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		e.t.Fatalf("write %s: %v", path, err)
	}
	return path
}

func (e *codexTestEnv) writeRollout(name, content string) string {
	e.t.Helper()
	return e.writeFile(filepath.Join(e.sessDir, name), content)
}

func (e *codexTestEnv) writeArchived(name, content string) string {
	e.t.Helper()
	return e.writeFile(filepath.Join(e.archDir, name), content)
}

func (e *codexTestEnv) seedSession(st *store.Store, uri string, updatedAt int64) {
	e.t.Helper()
	if err := st.UpsertSession(context.Background(), &store.Session{
		SessionURI: uri, Driver: "codex", Ownership: "observed", Status: "stopped", UpdatedAt: updatedAt,
	}); err != nil {
		e.t.Fatalf("UpsertSession %s: %v", uri, err)
	}
}

func (e *codexTestEnv) seedSource(st *store.Store, uri, fp string, cursor, mtimeMs int64) {
	e.t.Helper()
	if err := st.UpsertTranscriptSource(context.Background(), &store.TranscriptSource{
		SourceID: "codex:jsonl:" + fp, Driver: "codex", SessionURI: uri,
		SourceKind: "jsonl", Locator: fp, CursorToken: fmt.Sprintf("%d", cursor), MtimeMs: mtimeMs,
	}); err != nil {
		e.t.Fatalf("UpsertTranscriptSource %s: %v", fp, err)
	}
}

func (e *codexTestEnv) seedDirWatermark(st *store.Store, tsMs int64) {
	e.t.Helper()
	if err := st.UpsertTranscriptSource(context.Background(), &store.TranscriptSource{
		SourceID: "codex:jsonl:dirwatermark", Driver: "codex", SessionURI: "lap://codex/_dirwatermark",
		SourceKind: "watermark", Locator: e.codexHome, CursorToken: fmt.Sprintf("%d", tsMs), MtimeMs: tsMs,
	}); err != nil {
		e.t.Fatalf("seedDirWatermark: %v", err)
	}
}

func (e *codexTestEnv) seedLegacy(st *store.Store, uri, fp string, cursor, ts int64, events ...*store.TranscriptEvent) {
	e.t.Helper()
	e.seedSession(st, uri, ts)
	if len(events) > 0 {
		if err := st.InsertTranscriptEventsBatch(context.Background(), events); err != nil {
			e.t.Fatalf("InsertTranscriptEventsBatch: %v", err)
		}
	}
	e.seedSource(st, uri, fp, cursor, ts)
}

func codexMetaLine(ts, id, cwd string) string {
	return fmt.Sprintf(`{"timestamp":%q,"type":"session_meta","payload":{"id":%q,"cwd":%q}}`, ts, id, cwd)
}

func codexToolCallLine(ts, id, callID, name, input string) string {
	return fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"custom_tool_call","id":%q,"call_id":%q,"name":%q,"input":%q}}`, ts, id, callID, name, input)
}

func codexToolOutLine(ts, callID, text string) string {
	return fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"custom_tool_call_output","call_id":%q,"output":[{"type":"input_text","text":%q}]}}`, ts, callID, text)
}

func codexMsgLine(ts, id, role, text string) string {
	ct := "input_text"
	if role == "assistant" {
		ct = "output_text"
	}
	return fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","id":%q,"role":%q,"content":[{"type":%q,"text":%q}]}}`, ts, id, role, ct, text)
}

func codexFillerLines(n int) string {
	var b strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, `{"timestamp":"2026-12-23T20:00:%02dZ","type":"turn_context","payload":{"turn_id":"t%d"}}`+"\n", i%60, i)
	}
	return b.String()
}

func TestCodexToolInputsOutputsAndLegacyProjection(t *testing.T) {
	t.Parallel()

	// 1. custom_tool_call prefers `input` over `arguments` when both exist.
	execLine := map[string]any{
		"timestamp": "2026-12-23T06:00:01Z", "type": "response_item",
		"payload": map[string]any{
			"type": "custom_tool_call", "id": "ctc_1", "call_id": "call_1",
			"name": "exec", "input": "echo hello_from_input", "arguments": `{"cmd":"stale_arg"}`,
		},
	}
	evs := parseCodexLineEvents(execLine, maxSnippetBytes)
	if len(evs) != 1 || evs[0].Kind != "tool_call" || evs[0].ToolName != "exec" || evs[0].Text != "exec echo hello_from_input" {
		t.Fatalf("unexpected custom_tool_call parse: %+v", evs)
	}
	if leg, affected := codexLegacyV1ToolProjection(execLine, maxSnippetBytes); !affected || leg.Text != `exec {"cmd":"stale_arg"}` {
		t.Fatalf("expected legacy diff for input+arguments, got affected=%v leg=%+v", affected, leg)
	}

	// 2. custom_tool_call with whitespace input falls back to arguments.
	fallbackArgLine := map[string]any{
		"timestamp": "2026-12-23T06:00:02Z", "type": "response_item",
		"payload": map[string]any{
			"type": "custom_tool_call", "id": "ctc_2", "name": "exec", "input": "   ", "arguments": `{"path":"a/b.go"}`,
		},
	}
	evs = parseCodexLineEvents(fallbackArgLine, maxSnippetBytes)
	if len(evs) != 1 || evs[0].Text != `exec {"path":"a/b.go"}` || len(evs[0].FilesTouched) != 1 || evs[0].FilesTouched[0] != "a/b.go" {
		t.Fatalf("unexpected empty-input fallback: %+v", evs)
	}
	if _, affected := codexLegacyV1ToolProjection(fallbackArgLine, maxSnippetBytes); affected {
		t.Fatalf("expected no legacy diff when empty input falls back identically to arguments")
	}

	// 3. apply_patch extracts Add/Update/Delete/Move paths inside complete Begin/End blocks only.
	patchBody := strings.Join([]string{
		"*** Begin Patch\r", "*** Add File: docs/新增.md\r", "+hello\r",
		"*** Update File: pkg/old_name.go\r", "*** Move to: pkg/new_name.go\r",
		"*** Delete File: obsolete.txt\r", "*** Update File: docs/新增.md\r",
		"*** End Patch\r", "*** Begin Patch\r", "*** Update File: incomplete_should_ignore.go\r",
	}, "\n")
	patchLine := map[string]any{
		"timestamp": "2026-12-23T06:00:03Z", "type": "response_item",
		"payload": map[string]any{"type": "custom_tool_call", "id": "ctc_patch", "name": "apply_patch", "input": patchBody},
	}
	evs = parseCodexLineEvents(patchLine, maxSnippetBytes)
	wantFiles := marshalFilesTouched([]string{"docs/新增.md", "obsolete.txt", "pkg/new_name.go", "pkg/old_name.go"})
	if len(evs) != 1 || marshalFilesTouched(evs[0].FilesTouched) != wantFiles {
		t.Fatalf("apply_patch files mismatch: evs=%+v want=%s", evs, wantFiles)
	}

	// Non-apply_patch tool mentioning patch text must not extract files.
	nonPatchLine := map[string]any{
		"timestamp": "2026-12-23T06:00:04Z", "type": "response_item",
		"payload": map[string]any{"type": "custom_tool_call", "id": "ctc_script", "name": "exec", "input": patchBody},
	}
	if evs = parseCodexLineEvents(nonPatchLine, maxSnippetBytes); len(evs) != 1 || len(evs[0].FilesTouched) != 0 {
		t.Fatalf("non-apply_patch tool should not extract patch paths: %+v", evs)
	}

	// 4. Array tool output joins input_text/output_text and skips image/audio/encrypted/unknown.
	arrOutLine := map[string]any{
		"timestamp": "2026-12-23T06:00:05Z", "type": "response_item",
		"payload": map[string]any{
			"type": "custom_tool_call_output", "id": "ctco_1", "call_id": "call_1",
			"output": []any{
				map[string]any{"type": "input_text", "text": "line one"},
				map[string]any{"type": "input_image", "image_url": "data:image/png;base64,SECRETBASE64"},
				map[string]any{"type": "input_audio", "audio_url": "data:audio/wav;base64,AUDIODATA"},
				map[string]any{"type": "encrypted_content", "encrypted_content": "gAAAAAB_SECRET"},
				map[string]any{"type": "unknown_block", "text": "must_be_ignored"},
				map[string]any{"type": "output_text", "text": "line two"},
			},
		},
	}
	evs = parseCodexLineEvents(arrOutLine, maxSnippetBytes)
	if len(evs) != 1 || evs[0].Kind != "tool_result" || evs[0].Text != "line one\nline two" {
		t.Fatalf("unexpected array output parse: %+v", evs)
	}
	if leg, affected := codexLegacyV1ToolProjection(arrOutLine, maxSnippetBytes); !affected || leg.Text != "" {
		t.Fatalf("expected affected=true and empty v1 projection for array output, got affected=%v leg=%+v", affected, leg)
	}

	// 5. Pure-image output preserves event & seq with empty text and affected=false.
	imgOnlyLine := map[string]any{
		"timestamp": "2026-12-23T06:00:06Z", "type": "response_item",
		"payload": map[string]any{
			"type": "function_call_output", "id": "fco_img", "call_id": "call_img",
			"output": []any{map[string]any{"type": "input_image", "image_url": "data:image/jpeg;base64,AAAA"}},
		},
	}
	if evs = parseCodexLineEvents(imgOnlyLine, maxSnippetBytes); len(evs) != 1 || evs[0].Kind != "tool_result" || evs[0].Text != "" {
		t.Fatalf("pure-image output must emit 1 empty tool_result event: %+v", evs)
	}
	if _, affected := codexLegacyV1ToolProjection(imgOnlyLine, maxSnippetBytes); affected {
		t.Fatalf("pure-image output must not be marked affected")
	}

	// 6. Map output enforces type allowlist at every level.
	encMapLine := map[string]any{
		"timestamp": "2026-12-23T06:00:07Z", "type": "response_item",
		"payload": map[string]any{
			"type": "function_call_output", "id": "fco_enc",
			"output": map[string]any{"type": "encrypted_content", "text": "should_not_extract", "encrypted_content": "cipher"},
		},
	}
	if evs = parseCodexLineEvents(encMapLine, maxSnippetBytes); len(evs) != 1 || evs[0].Text != "" {
		t.Fatalf("encrypted map output must be ignored: %+v", evs)
	}
}

func TestCodexInPlaceUpgradeCASLifecycleAndFairScheduling(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	t.Setenv("LAP_HOME", filepath.Join(env.tmp, "lap"))
	env.dbPath = filepath.Join(env.tmp, "lap", "state.db")
	st := env.openStore()

	// Write a Codex rollout with >200 tool events (multi-batch), CRLF lines, custom_tool_call + array output.
	threadID := "codex-upgrade-multi-1"
	sessionURI := "lap://codex/" + threadID
	var rawBuf strings.Builder
	rawBuf.WriteString(codexMetaLine("2026-12-23T06:00:00Z", threadID, "/repo/app") + "\r\n")

	type seededRow struct {
		offset, rawLen, ts               int64
		turnID, kind, role, tool, oldTxt string
		nullTxt                          bool
	}
	var seeded []seededRow
	const pairCount = 110
	for i := 0; i < pairCount; i++ {
		tsT := time.Date(2026, 12, 23, 6, 0, 1+i, 0, time.UTC)
		tsStr, tsMs := tsT.Format(time.RFC3339), tsT.UnixMilli()
		callID, outID := fmt.Sprintf("ctc_%03d", i), fmt.Sprintf("ctco_%03d", i)

		callLine := codexToolCallLine(tsStr, callID, callID, "exec", fmt.Sprintf("echo UNIQUE_CMD_%03d", i))
		callOff := int64(rawBuf.Len())
		rawBuf.WriteString(callLine + "\r\n")
		seeded = append(seeded, seededRow{offset: callOff, rawLen: int64(len(callLine)), ts: tsMs, turnID: callID, kind: "tool_call", role: "assistant", tool: "exec", oldTxt: "exec"})

		outLine := fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"custom_tool_call_output","id":%q,"call_id":%q,"output":[{"type":"input_text","text":"OUT_TOKEN_%03d"}]}}`, tsStr, outID, callID, i)
		outOff := int64(rawBuf.Len())
		rawBuf.WriteString(outLine + "\r\n")
		seeded = append(seeded, seededRow{offset: outOff, rawLen: int64(len(outLine)), ts: tsMs, turnID: outID, kind: "tool_result", role: "tool", nullTxt: i%10 == 0})
	}
	rolloutPath := env.writeRollout("rollout-2026-12-23T06-00-00-"+threadID+".jsonl", rawBuf.String())

	// Seed legacy v1 rows (including SQL NULL text_snippet on every 10th tool_result).
	env.seedSession(st, sessionURI, time.Now().UnixMilli())
	rawDB, err := sql.Open("sqlite", env.dbPath)
	if err != nil {
		t.Fatalf("sql.Open rawDB: %v", err)
	}
	defer rawDB.Close()
	if _, err := rawDB.ExecContext(ctx, `INSERT OR IGNORE INTO transcript_session_refs (session_uri) VALUES (?)`, sessionURI); err != nil {
		t.Fatalf("seed session_ref: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `INSERT OR IGNORE INTO transcript_path_refs (raw_file) VALUES (?)`, rolloutPath); err != nil {
		t.Fatalf("seed path_ref: %v", err)
	}
	for idx, r := range seeded {
		var snip any = r.oldTxt
		if r.nullTxt {
			snip = nil
		}
		res, err := rawDB.ExecContext(ctx, `
			INSERT INTO transcript_events (session_ref_id, turn_id, seq, role, kind, tool_name, files_touched, snippet_codec, text_snippet, snippet_blob, raw_file_ref_id, raw_offset, raw_len, created_at)
			VALUES (
				(SELECT id FROM transcript_session_refs WHERE session_uri = ?),
				?, ?, ?, ?, ?, '', 0, ?, NULL,
				(SELECT id FROM transcript_path_refs WHERE raw_file = ?),
				?, ?, ?
			)
		`, sessionURI, r.turnID, idx+1, r.role, r.kind, r.tool, snip, rolloutPath, r.offset, r.rawLen, r.ts)
		if err != nil {
			t.Fatalf("seed event %d: %v", idx, err)
		}
		evID, _ := res.LastInsertId()
		ftsSnip := r.oldTxt
		if r.nullTxt {
			ftsSnip = ""
		}
		if _, err := rawDB.ExecContext(ctx, `INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched) VALUES (?, ?, ?, '')`, evID, ftsSnip, r.tool); err != nil {
			t.Fatalf("seed fts %d: %v", idx, err)
		}
	}
	env.seedSource(st, sessionURI, rolloutPath, int64(rawBuf.Len()), 1000)

	// Seed 25 missing Codex sources with NEWER mtime_ms (anti-starvation) + 1 retention-pruned source (0 events).
	for i := 0; i < 25; i++ {
		missingPath := filepath.Join(env.sessDir, fmt.Sprintf("missing-%02d.jsonl", i))
		env.seedSource(st, fmt.Sprintf("lap://codex/missing-%02d", i), missingPath, 500, 9_000_000+int64(i))
	}
	prunedID := "codex-pruned-1"
	prunedContent := codexMetaLine("2026-12-23T05:00:00Z", prunedID, "") + "\n" + codexToolCallLine("2026-12-23T05:00:01Z", "ctc_p", "ctc_p", "exec", "echo pruned") + "\n"
	prunedPath := env.writeRollout("rollout-2026-12-23T05-00-00-"+prunedID+".jsonl", prunedContent)
	env.seedSource(st, "lap://codex/"+prunedID, prunedPath, int64(len(prunedContent)), 500)

	beforeEvs, err := st.ListTranscriptEvents(ctx, sessionURI)
	if err != nil || len(beforeEvs) != pairCount*2 {
		t.Fatalf("unexpected seeded events: len=%d err=%v", len(beforeEvs), err)
	}

	// Warm SyncAll walks past all 25 missing sources and upgrades both valid sources.
	rep, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}})
	if err != nil || rep.CodexEventsUpgraded != pairCount*2 || rep.CodexUpgradePending {
		t.Fatalf("SyncAll mismatch: rep=%+v err=%v", rep, err)
	}
	if _, mErr := st.GetTranscriptSource(ctx, store.CodexUpgradeSourceID(filepath.Join(env.sessDir, "missing-00.jsonl"))); !errors.Is(mErr, sql.ErrNoRows) {
		t.Fatalf("vanished source must not persist a suppression marker, got err=%v", mErr)
	}
	if pending, pErr := HasPendingCodexUpgradeOnDisk(ctx, st); pErr != nil || pending {
		t.Fatalf("expected HasPendingCodexUpgradeOnDisk=false, got pending=%v err=%v", pending, pErr)
	}

	// Verify exact id/seq/offset preservation, upgraded text (including former NULLs), and FTS5 recall.
	afterEvs, err := st.ListTranscriptEvents(ctx, sessionURI)
	if err != nil || len(afterEvs) != len(beforeEvs) {
		t.Fatalf("event count changed: before=%d after=%d err=%v", len(beforeEvs), len(afterEvs), err)
	}
	for i := range beforeEvs {
		if afterEvs[i].ID != beforeEvs[i].ID || afterEvs[i].Seq != beforeEvs[i].Seq || afterEvs[i].RawOffset != beforeEvs[i].RawOffset || afterEvs[i].RawLen != beforeEvs[i].RawLen {
			t.Fatalf("row %d identity/offset drifted: before=%+v after=%+v", i, beforeEvs[i], afterEvs[i])
		}
	}
	if afterEvs[0].TextSnippet != "exec echo UNIQUE_CMD_000" || afterEvs[1].TextSnippet != "OUT_TOKEN_000" || afterEvs[len(afterEvs)-1].TextSnippet != fmt.Sprintf("OUT_TOKEN_%03d", pairCount-1) {
		t.Fatalf("unexpected upgraded snippets: first=%q second=%q last=%q", afterEvs[0].TextSnippet, afterEvs[1].TextSnippet, afterEvs[len(afterEvs)-1].TextSnippet)
	}
	if hits, err := st.SearchTranscriptsRich(ctx, store.SearchOpts{Query: "OUT_TOKEN_000", Driver: "codex", Limit: 5}); err != nil || len(hits) != 1 || hits[0].SessionURI != sessionURI || hits[0].Seq != 2 {
		t.Fatalf("FTS5 search failed for upgraded NULL tool_result: hits=%+v err=%v", hits, err)
	}
	if hits, err := st.SearchTranscriptsRich(ctx, store.SearchOpts{Query: "UNIQUE_CMD_109", Driver: "codex", Limit: 5}); err != nil || len(hits) != 1 || hits[0].Seq != pairCount*2-1 {
		t.Fatalf("FTS5 search failed for upgraded batch-2 tool_call: hits=%+v err=%v", hits, err)
	}

	// Pruned session stays pruned while marker advances; watermark hidden from ListTranscriptSourcesForSession; purge deletes both.
	if prunedEvs, err := st.ListTranscriptEvents(ctx, "lap://codex/"+prunedID); err != nil || len(prunedEvs) != 0 {
		t.Fatalf("pruned session must not resurrect events: len=%d err=%v", len(prunedEvs), err)
	}
	if upOff, valid, err := st.GetCodexSourceUpgradeOffset(ctx, "lap://codex/"+prunedID, prunedPath); err != nil || !valid || upOff != int64(len(prunedContent)) {
		t.Fatalf("expected pruned upgrade marker at %d, got off=%d valid=%v err=%v", len(prunedContent), upOff, valid, err)
	}
	if sessSources, err := st.ListTranscriptSourcesForSession(ctx, sessionURI); err != nil || len(sessSources) != 1 || sessSources[0].SourceKind != "jsonl" {
		t.Fatalf("ListTranscriptSourcesForSession must exclude watermark companion rows: %+v err=%v", sessSources, err)
	}
	if err := st.PurgeSessionTranscriptEventsByRawSubstr(ctx, sessionURI, filepath.Base(rolloutPath)); err != nil {
		t.Fatalf("PurgeSessionTranscriptEventsByRawSubstr: %v", err)
	}
	if _, err := st.GetTranscriptSource(ctx, store.CodexUpgradeSourceID(rolloutPath)); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected companion upgrade marker purged with source, got err=%v", err)
	}

	// Strict decimal offset comparison: stale marker "100" > source cursor "90" rejected and listed stale.
	env.seedSource(st, "lap://codex/"+prunedID, prunedPath, 90, 600)
	if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID: store.CodexUpgradeSourceID(prunedPath), Driver: "codex", SessionURI: "lap://codex/" + prunedID,
		SourceKind: "watermark", Locator: prunedPath, CursorToken: "100", MtimeMs: 500,
	}); err != nil {
		t.Fatal(err)
	}
	if _, valid, err := st.GetCodexSourceUpgradeOffset(ctx, "lap://codex/"+prunedID, prunedPath); err != nil || valid {
		t.Fatalf("marker 100 > source 90 must be rejected, got valid=%v err=%v", valid, err)
	}
	stalePage, _, _, _, err := st.ListStaleCodexUpgradeSourcesPage(ctx, 0, "", false, 100)
	if err != nil {
		t.Fatal(err)
	}
	foundShorter := false
	for _, s := range stalePage {
		if s.Source.Locator == prunedPath && !s.HasValidMarker && s.SourceCursor == 90 {
			foundShorter = true
		}
	}
	if !foundShorter {
		t.Fatalf("expected source cursor=90 with stale marker=100 in stale list")
	}
}

func TestCodexUpgradeCASConflictRollbackAndV1Interleaving(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	threadID := "codex-cas-interleave-1"
	sessionURI := "lap://codex/" + threadID
	l1 := codexMetaLine("2026-12-23T06:00:00Z", threadID, "/repo")
	l2 := codexToolCallLine("2026-12-23T06:00:01Z", "ctc_a", "ctc_a", "exec", "echo SEG_ONE")
	part1 := l1 + "\n" + l2 + "\n"
	filePath := env.writeRollout("rollout-2026-12-23T06-00-00-"+threadID+".jsonl", part1)

	// Step 1: Fresh v2 sync advances marker to len(part1).
	rep := &SyncReport{}
	if !syncCodexJSONLFile(ctx, st, filePath, rep) {
		t.Fatalf("sync part1 failed: %+v", rep.Warnings)
	}
	if off, valid, err := st.GetCodexSourceUpgradeOffset(ctx, sessionURI, filePath); err != nil || !valid || off != int64(len(part1)) {
		t.Fatalf("expected marker at %d, got off=%d valid=%v err=%v", len(part1), off, valid, err)
	}

	// Step 2: Simulate older v1 CLI appending l3 directly via CommitTranscriptDelta.
	l3 := codexToolOutLine("2026-12-23T06:00:02Z", "ctc_a", "OLD_CLI_SEGMENT")
	part2 := env.writeFile(filePath, part1+l3+"\n")
	_ = part2
	prevSrc, err := st.GetTranscriptSource(ctx, "codex:jsonl:"+filePath)
	if err != nil {
		t.Fatal(err)
	}
	v1Ev := &store.TranscriptEvent{
		SessionURI: sessionURI, TurnID: "ctc_a", Role: "tool", Kind: "tool_result", TextSnippet: "",
		RawFile: filePath, RawOffset: int64(len(part1)), RawLen: int64(len(l3)),
		CreatedAt: time.Date(2026, 12, 23, 6, 0, 2, 0, time.UTC).UnixMilli(),
	}
	if _, err := st.CommitTranscriptDelta(ctx, prevSrc, &store.TranscriptSource{
		SourceID: "codex:jsonl:" + filePath, Driver: "codex", SessionURI: sessionURI,
		SourceKind: "jsonl", Locator: filePath, CursorToken: fmt.Sprintf("%d", len(part1)+len(l3)+1), MtimeMs: time.Now().UnixMilli(),
	}, []*store.TranscriptEvent{v1Ev}); err != nil {
		t.Fatal(err)
	}

	// Step 3: CAS conflict rolls back BOTH transcript_events AND transcript_fts.
	stateSnap, err := st.GetCodexUpgradeSourceState(ctx, filePath)
	if err != nil {
		t.Fatal(err)
	}
	wrongMarker := *stateSnap.Marker
	wrongMarker.CursorToken = "999999"
	evsBefore, _ := st.ListTranscriptEvents(ctx, sessionURI)
	targetEv := evsBefore[len(evsBefore)-1]
	_, conflictErr := st.CommitCodexInPlaceUpgradeBatch(ctx, store.CodexUpgradeCommitReq{
		SourceID: stateSnap.Source.SourceID, ExpectedSessionURI: sessionURI, ExpectedLocator: filePath,
		SnapshotCursor: stateSnap.SourceCursor, PrevMarker: &wrongMarker, NextUpgradeOffset: stateSnap.SourceCursor,
		Updates: []store.CodexEventUpgrade{{
			ID: targetEv.ID, SessionURI: sessionURI, RawFile: filePath,
			RawOffset: targetEv.RawOffset, RawLen: targetEv.RawLen, NewTextSnippet: "SHOULD_ROLLBACK_TOKEN",
		}},
	})
	if !errors.Is(conflictErr, store.ErrCodexUpgradeConflict) {
		t.Fatalf("expected ErrCodexUpgradeConflict, got %v", conflictErr)
	}
	if hits, _ := st.SearchTranscriptsRich(ctx, store.SearchOpts{Query: "SHOULD_ROLLBACK_TOKEN", Driver: "codex"}); len(hits) != 0 {
		t.Fatalf("FTS5 must not retain rolled-back text: %+v", hits)
	}

	// Step 4: Append l4 and sync -> repairs v1 segment l3 AND indexes l4 with zero duplicate seq.
	l4 := codexToolCallLine("2026-12-23T06:00:03Z", "ctc_c", "ctc_c", "exec", "echo SEG_THREE")
	part3 := part1 + l3 + "\n" + l4 + "\n"
	env.writeFile(filePath, part3)
	if !syncCodexJSONLFile(ctx, st, filePath, &SyncReport{}) {
		t.Fatalf("sync part3 failed")
	}
	finalEvs, err := st.ListTranscriptEvents(ctx, sessionURI)
	if err != nil || len(finalEvs) != 3 || finalEvs[0].TextSnippet != "exec echo SEG_ONE" || finalEvs[1].TextSnippet != "OLD_CLI_SEGMENT" || finalEvs[2].TextSnippet != "exec echo SEG_THREE" {
		t.Fatalf("unexpected texts after interleave repair: %+v err=%v", finalEvs, err)
	}
	if off, valid, err := st.GetCodexSourceUpgradeOffset(ctx, sessionURI, filePath); err != nil || !valid || off != int64(len(part3)) {
		t.Fatalf("expected final marker at %d, got off=%d valid=%v err=%v", len(part3), off, valid, err)
	}
}

func TestCodexHydrationSecurityBoundaries(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)

	threadID := "codex-upgrade-guard-1"
	sessionURI := "lap://codex/" + threadID
	l1 := codexMetaLine("2026-12-23T06:00:00Z", threadID, "/repo")
	l2 := `{"timestamp":"2026-12-23T06:00:01Z","type":"response_item","payload":{"type":"function_call_output","id":"fco_1","call_id":"call_1","output":[{"type":"input_text","text":"TAMPERED_SECRET_PAYLOAD"}]}}`
	content := l1 + "\n" + l2 + "\n"
	rolloutPath := env.writeRollout("rollout-2026-12-23T06-00-00-"+threadID+".jsonl", content)

	ev := store.TranscriptEvent{
		ID: 1, SessionURI: sessionURI, TurnID: "fco_1", Seq: 1, Role: "tool", Kind: "tool_result",
		RawFile: rolloutPath, RawOffset: int64(len(l1) + 1), RawLen: int64(len(l2)),
		CreatedAt: time.Date(2026, 12, 23, 6, 0, 1, 0, time.UTC).UnixMilli(),
	}

	// 1. Inside upgraded prefix & straddling upgrade boundary MUST reject; outside allowed with LegacyProjection=true.
	upgradedThrough := int64(len(content))
	if _, err := HydrateTranscriptEventTextWithOptions(ctx, "codex", ev, nil, HydrateOptions{AllowLegacyCodexProjection: true, CodexUpgradedThrough: &upgradedThrough}); !errors.Is(err, ErrRawSourceChanged) {
		t.Fatalf("expected ErrRawSourceChanged inside upgraded prefix, got %v", err)
	}
	straddle := ev.RawOffset + 5
	if _, err := HydrateTranscriptEventTextWithOptions(ctx, "codex", ev, nil, HydrateOptions{AllowLegacyCodexProjection: true, CodexUpgradedThrough: &straddle}); !errors.Is(err, ErrRawSourceChanged) {
		t.Fatalf("expected ErrRawSourceChanged when straddling upgrade boundary, got %v", err)
	}
	unUpgraded := int64(0)
	if hyd, err := HydrateTranscriptEventTextWithOptions(ctx, "codex", ev, nil, HydrateOptions{AllowLegacyCodexProjection: true, CodexUpgradedThrough: &unUpgraded}); err != nil || !hyd.LegacyProjection || hyd.Text != "TAMPERED_SECRET_PAYLOAD" {
		t.Fatalf("expected legacy hydration outside upgraded prefix, got hyd=%+v err=%v", hyd, err)
	}

	// 2. Rogue file outside CODEX_HOME forging session_meta MUST fail SameFile check.
	rogueEv := ev
	rogueEv.RawFile = env.writeFile(filepath.Join(env.tmp, "rogue.jsonl"), content)
	if _, err := HydrateTranscriptEventTextWithOptions(ctx, "codex", rogueEv, nil, HydrateOptions{AllowLegacyCodexProjection: true}); !errors.Is(err, ErrRawSourceChanged) {
		t.Fatalf("expected ErrRawSourceChanged for forged file outside CODEX_HOME, got %v", err)
	}

	// 3. File without session_meta (filename-only) MUST fail legacy compatibility.
	noMetaID := "codex-nometa-1"
	noMetaEv := ev
	noMetaEv.SessionURI = "lap://codex/" + noMetaID
	noMetaEv.RawFile = env.writeRollout("rollout-2026-12-23T06-00-00-"+noMetaID+".jsonl", l2+"\n")
	noMetaEv.RawOffset = 0
	if _, err := HydrateTranscriptEventTextWithOptions(ctx, "codex", noMetaEv, nil, HydrateOptions{AllowLegacyCodexProjection: true}); !errors.Is(err, ErrRawSourceChanged) {
		t.Fatalf("expected ErrRawSourceChanged for legacy hydration without session_meta, got %v", err)
	}

	// 4. Atomic swap to another session's file MUST be rejected on fresh request.
	cache := NewHydrationCache()
	defer cache.Close()
	if hyd, err := HydrateTranscriptEventTextWithOptions(ctx, "codex", ev, nil, HydrateOptions{AllowLegacyCodexProjection: true, Cache: cache}); err != nil || hyd.Text != "TAMPERED_SECRET_PAYLOAD" {
		t.Fatalf("initial cached hydration failed: hyd=%+v err=%v", hyd, err)
	}
	swappedPath := env.writeFile(rolloutPath+".tmp", strings.ReplaceAll(content, threadID, "other-session-999"))
	if err := os.Rename(swappedPath, rolloutPath); err != nil {
		t.Fatal(err)
	}
	if _, err := HydrateTranscriptEventTextWithOptions(ctx, "codex", ev, nil, HydrateOptions{AllowLegacyCodexProjection: true}); !errors.Is(err, ErrRawSourceChanged) {
		t.Fatalf("fresh request must reject swapped file, got %v", err)
	}
}

func TestCodexBackfillCrossRoundRotationOver100BrokenSources(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	// Seed 105 truncated broken newer sources (> codexWarmUpgradeMaxScanned=100) + 1 valid older source (#106).
	baseNewMtime := time.Now().UnixMilli()
	brokenFileTime := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	for i := 0; i < 105; i++ {
		p := env.writeRollout(fmt.Sprintf("missing-starve-%03d.jsonl", i), "{}\n")
		_ = os.Chtimes(p, brokenFileTime, brokenFileTime)
		env.seedSource(st, fmt.Sprintf("lap://codex/missing-starve-%03d", i), p, 500, baseNewMtime+int64(i))
	}

	threadID := "codex-starve-target-106"
	sessionURI := "lap://codex/" + threadID
	l1 := codexMetaLine("2026-12-20T01:00:00Z", threadID, "/repo")
	l2 := codexToolCallLine("2026-12-20T01:00:01Z", "ctc_106", "ctc_106", "exec", "echo REACHED_PAST_100")
	raw := l1 + "\n" + l2 + "\n"
	validPath := env.writeRollout("rollout-2026-12-20T01-00-00-"+threadID+".jsonl", raw)
	oldTime := time.Date(2026, 12, 20, 1, 0, 0, 0, time.UTC)
	_ = os.Chtimes(validPath, oldTime, oldTime)

	env.seedLegacy(st, sessionURI, validPath, int64(len(raw)), oldTime.UnixMilli(), &store.TranscriptEvent{
		SessionURI: sessionURI, TurnID: "ctc_106", Seq: 1, Role: "assistant", Kind: "tool_call",
		ToolName: "exec", TextSnippet: "exec", RawFile: validPath, RawOffset: int64(len(l1) + 1), RawLen: int64(len(l2)),
		CreatedAt: time.Date(2026, 12, 20, 1, 0, 1, 0, time.UTC).UnixMilli(),
	})
	env.seedDirWatermark(st, time.Now().UnixMilli())

	// Round 1 hits 100-source cap; Round 2 resumes past #100 and upgrades #106!
	if rep1, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep1.CodexEventsUpgraded != 0 || !rep1.CodexUpgradePending {
		t.Fatalf("round 1 mismatch: rep1=%+v err=%v", rep1, err)
	}
	if rep2, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep2.CodexEventsUpgraded != 1 {
		t.Fatalf("round 2 mismatch: rep2=%+v err=%v", rep2, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, sessionURI); err != nil || len(evs) != 1 || evs[0].TextSnippet != "exec echo REACHED_PAST_100" {
		t.Fatalf("expected source #106 upgraded, got evs=%+v err=%v", evs, err)
	}
}

func TestCodexUpgradePartialBatchCASRollback(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	sessionURI := "lap://codex/partial-rollback-1"
	filePath := filepath.Join(env.tmp, "rollout.jsonl")
	env.seedLegacy(st, sessionURI, filePath, 100, 1000,
		&store.TranscriptEvent{SessionURI: sessionURI, TurnID: "t1", Seq: 1, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec", RawFile: filePath, RawOffset: 10, RawLen: 20, CreatedAt: 1000},
		&store.TranscriptEvent{SessionURI: sessionURI, TurnID: "t2", Seq: 2, Role: "tool", Kind: "tool_result", RawFile: filePath, RawOffset: 40, RawLen: 20, CreatedAt: 1001},
	)
	evs, err := st.ListTranscriptEvents(ctx, sessionURI)
	if err != nil || len(evs) != 2 {
		t.Fatalf("list events: len=%d err=%v", len(evs), err)
	}

	// Row 1 matches, Row 2 mismatches -> ENTIRE transaction (rows + FTS5 + marker) must roll back!
	_, err = st.CommitCodexInPlaceUpgradeBatch(ctx, store.CodexUpgradeCommitReq{
		SourceID: "codex:jsonl:" + filePath, ExpectedSessionURI: sessionURI, ExpectedLocator: filePath,
		SnapshotCursor: 100, NextUpgradeOffset: 100,
		Updates: []store.CodexEventUpgrade{
			{ID: evs[0].ID, SessionURI: sessionURI, RawFile: filePath, RawOffset: 10, RawLen: 20, OldTextSnippet: "exec", NewTextSnippet: "exec PARTIAL_ROLLBACK_FIRST_TOKEN"},
			{ID: evs[1].ID, SessionURI: sessionURI, RawFile: filePath, RawOffset: 40, RawLen: 20, OldTextSnippet: "WRONG_OLD_SNIPPET", NewTextSnippet: "SECOND_TOKEN"},
		},
	})
	if !errors.Is(err, store.ErrCodexUpgradeConflict) {
		t.Fatalf("expected ErrCodexUpgradeConflict, got %v", err)
	}
	if afterEvs, err := st.ListTranscriptEvents(ctx, sessionURI); err != nil || len(afterEvs) != 2 || afterEvs[0].TextSnippet != "exec" || afterEvs[1].TextSnippet != "" {
		t.Fatalf("expected full rollback, got %+v err=%v", afterEvs, err)
	}
	if hits, _ := st.SearchTranscriptsRich(ctx, store.SearchOpts{Query: "PARTIAL_ROLLBACK_FIRST_TOKEN", Driver: "codex"}); len(hits) != 0 {
		t.Fatalf("FTS5 must roll back row 1: %+v", hits)
	}
	if _, mErr := st.GetTranscriptSource(ctx, store.CodexUpgradeSourceID(filePath)); !errors.Is(mErr, sql.ErrNoRows) {
		t.Fatalf("upgrade marker must not be created on rollback, got err=%v", mErr)
	}
}

func TestCodexBackfillPersistsCursorOnContextCancellation(t *testing.T) {
	baseCtx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	baseNewMtime := time.Now().UnixMilli()
	brokenFileTime := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	for i := 0; i < 45; i++ {
		p := env.writeRollout(fmt.Sprintf("missing-timeout-%03d.jsonl", i), "{}\n")
		_ = os.Chtimes(p, brokenFileTime, brokenFileTime)
		env.seedSource(st, fmt.Sprintf("lap://codex/missing-timeout-%03d", i), p, 500, baseNewMtime+int64(i))
	}

	threadID := "codex-timeout-target-46"
	sessionURI := "lap://codex/" + threadID
	l1 := codexMetaLine("2026-12-20T02:00:00Z", threadID, "/repo")
	l2 := codexToolCallLine("2026-12-20T02:00:01Z", "ctc_46", "ctc_46", "exec", "echo RESUMED_AFTER_TIMEOUT")
	raw := l1 + "\n" + l2 + "\n"
	validPath := env.writeRollout("rollout-2026-12-20T02-00-00-"+threadID+".jsonl", raw)
	oldTime := time.Date(2026, 12, 20, 2, 0, 0, 0, time.UTC)
	_ = os.Chtimes(validPath, oldTime, oldTime)

	env.seedLegacy(st, sessionURI, validPath, int64(len(raw)), oldTime.UnixMilli(), &store.TranscriptEvent{
		SessionURI: sessionURI, TurnID: "ctc_46", Seq: 1, Role: "assistant", Kind: "tool_call",
		ToolName: "exec", TextSnippet: "exec", RawFile: validPath, RawOffset: int64(len(l1) + 1), RawLen: int64(len(l2)),
		CreatedAt: time.Date(2026, 12, 20, 2, 0, 1, 0, time.UTC).UnixMilli(),
	})
	env.seedDirWatermark(st, time.Now().UnixMilli())
	defer func() { testCodexUpgradeAfterItem = nil }()

	// Rounds 1 & 2: cancel deterministically after 20 sources (<100 cap); cursor must persist at 025 then 005.
	wantRoundCursorIdx := []int{25, 5}
	for round := 1; round <= 2; round++ {
		rCtx, cancel := context.WithCancel(baseCtx)
		testCodexUpgradeAfterItem = func(scanned int) {
			if scanned >= 20 {
				cancel()
			}
		}
		rep, _ := SyncAll(rCtx, st, SyncOptions{Drivers: []string{"codex"}})
		cancel()
		if rep.CodexEventsUpgraded != 0 || !rep.CodexUpgradePending {
			t.Fatalf("round %d expected partial cancelled scan, got %+v", round, rep)
		}
		cur, curErr := st.GetTranscriptSource(baseCtx, store.CodexUpgradeScanCursorSourceID)
		wantIdx := wantRoundCursorIdx[round-1]
		wantLocator := "codex:jsonl:" + filepath.Join(env.sessDir, fmt.Sprintf("missing-timeout-%03d.jsonl", wantIdx))
		if curErr != nil || cur == nil || cur.CursorToken != "1" || cur.Locator != wantLocator || cur.MtimeMs != baseNewMtime+int64(wantIdx) {
			t.Fatalf("round %d cursor mismatch: got cur=%+v err=%v", round, cur, curErr)
		}
	}

	// Round 3 resumes past first 40 broken sources and upgrades #46.
	testCodexUpgradeAfterItem = nil
	if rep3, err := SyncAll(baseCtx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep3.CodexEventsUpgraded != 1 {
		t.Fatalf("round 3 mismatch: rep3=%+v err=%v", rep3, err)
	}
	if evs, err := st.ListTranscriptEvents(baseCtx, sessionURI); err != nil || len(evs) != 1 || evs[0].TextSnippet != "exec echo RESUMED_AFTER_TIMEOUT" {
		t.Fatalf("expected source #46 upgraded, got evs=%+v err=%v", evs, err)
	}
}

func TestCodexMissingSourceMarkerLifecycleAndReappearance(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	threadID := "codex-reappear-1"
	sessionURI := "lap://codex/" + threadID
	rolloutPath := filepath.Join(env.sessDir, "rollout-2026-12-23T08-00-00-"+threadID+".jsonl")
	l1 := codexMetaLine("2026-12-23T08:00:00Z", threadID, "/repo")
	l2 := codexToolCallLine("2026-12-23T08:00:01Z", "ctc_r1", "ctc_r1", "exec", "echo ALREADY_UPGRADED_PREFIX")
	l3 := codexToolCallLine("2026-12-23T08:00:02Z", "ctc_r2", "ctc_r2", "exec", "echo REAPPEARED_SUFFIX_TOKEN")
	raw := l1 + "\n" + l2 + "\n" + l3 + "\n"
	off2 := int64(len(l1) + 1)
	off3 := off2 + int64(len(l2)+1)

	env.seedLegacy(st, sessionURI, rolloutPath, int64(len(raw)), 1000,
		&store.TranscriptEvent{SessionURI: sessionURI, TurnID: "ctc_r1", Seq: 1, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec echo ALREADY_UPGRADED_PREFIX", RawFile: rolloutPath, RawOffset: off2, RawLen: int64(len(l2)), CreatedAt: time.Date(2026, 12, 23, 8, 0, 1, 0, time.UTC).UnixMilli()},
		&store.TranscriptEvent{SessionURI: sessionURI, TurnID: "ctc_r2", Seq: 2, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec", RawFile: rolloutPath, RawOffset: off3, RawLen: int64(len(l3)), CreatedAt: time.Date(2026, 12, 23, 8, 0, 2, 0, time.UTC).UnixMilli()},
	)
	if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID: store.CodexUpgradeSourceID(rolloutPath), Driver: "codex", SessionURI: sessionURI,
		SourceKind: "watermark", Locator: rolloutPath, CursorToken: fmt.Sprintf("%d", off3), MtimeMs: 1000,
	}); err != nil {
		t.Fatal(err)
	}
	env.seedDirWatermark(st, time.Now().UnixMilli())

	// Absent file: warm SyncAll skips without overwriting existing partial marker [0, off3).
	if rep1, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep1.CodexUpgradePending {
		t.Fatalf("vanished file sync mismatch: rep1=%+v err=%v", rep1, err)
	}
	if upOff, valid, err := st.GetCodexSourceUpgradeOffset(ctx, sessionURI, rolloutPath); err != nil || !valid || upOff != off3 {
		t.Fatalf("must preserve verified prefix %d, got off=%d valid=%v err=%v", off3, upOff, valid, err)
	}
	if pending, err := HasPendingCodexUpgradeOnDisk(ctx, st); err != nil || pending {
		t.Fatalf("expected HasPendingCodexUpgradeOnDisk=false while vanished, got %v err=%v", pending, err)
	}

	// Restored file with OLD mtime behind dirwatermark: immediately detected & upgraded on warm SyncAll.
	env.writeFile(rolloutPath, raw)
	oldRestored := time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC)
	_ = os.Chtimes(rolloutPath, oldRestored, oldRestored)
	if pending, err := HasPendingCodexUpgradeOnDisk(ctx, st); err != nil || !pending {
		t.Fatalf("restored file must trigger HasPendingCodexUpgradeOnDisk=true, got %v err=%v", pending, err)
	}
	if rep2, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep2.CodexEventsUpgraded != 1 || rep2.CodexUpgradePending {
		t.Fatalf("warm SyncAll after restore failed: rep2=%+v err=%v", rep2, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, sessionURI); err != nil || len(evs) != 2 || evs[1].TextSnippet != "exec echo REAPPEARED_SUFFIX_TOKEN" {
		t.Fatalf("row 2 not upgraded after restore: evs=%+v err=%v", evs, err)
	}

	// Broken symlink must fail closed (CodexUpgradePending=true, no marker written).
	brokenLink := filepath.Join(env.sessDir, "rollout-2026-12-23T08-05-00-codex-broken-link.jsonl")
	if err := os.Symlink(filepath.Join(env.tmp, "nonexistent-target.jsonl"), brokenLink); err != nil {
		t.Fatal(err)
	}
	env.seedSource(st, "lap://codex/codex-broken-link", brokenLink, 120, time.Now().UnixMilli())
	if rep3, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || !rep3.CodexUpgradePending {
		t.Fatalf("broken symlink must fail closed: rep3=%+v err=%v", rep3, err)
	}
	if _, mErr := st.GetTranscriptSource(ctx, store.CodexUpgradeSourceID(brokenLink)); !errors.Is(mErr, sql.ErrNoRows) {
		t.Fatalf("broken symlink must not receive a marker, got err=%v", mErr)
	}
	if pending, err := HasPendingCodexUpgradeOnDisk(ctx, st); err != nil || !pending {
		t.Fatalf("broken symlink must keep HasPendingCodexUpgradeOnDisk=true, got %v err=%v", pending, err)
	}
}

func TestCodexForkedSubagentMultiSessionMetaAndSelfHeal(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	parentID := "019d2b24-1111-7000-8000-000000000001"
	grandParentID := "019d2b24-0000-7000-8000-000000000000"
	freshChildID := "019d2b24-2222-7000-8000-000000000002"
	legacyChildID := "019d2b24-3333-7000-8000-000000000003"
	splitChildID := "019d2b24-4444-7000-8000-000000000004"
	spoofParentID := "019d2b24-5555-7000-8000-000000000005"

	// 1. Fresh 2-hop forked subagent rollout (child -> parent -> grandparent).
	env.writeRollout("rollout-2026-12-23T09-00-00-"+freshChildID+".jsonl", strings.Join([]string{
		fmt.Sprintf(`{"timestamp":"2026-12-23T09:00:00Z","type":"session_meta","payload":{"id":%q,"forked_from_id":%q,"cwd":"/work/child","git":{"branch":"feat/child"},"source":{"subagent":{"thread_spawn":{"parent_thread_id":%q}}}}}`, freshChildID, parentID, parentID),
		fmt.Sprintf(`{"timestamp":"2026-12-23T08:50:00Z","type":"session_meta","payload":{"id":%q,"forked_from_id":%q,"cwd":"/work/parent","git":{"branch":"main"},"source":"vscode"}}`, parentID, grandParentID),
		fmt.Sprintf(`{"timestamp":"2026-12-23T08:40:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/work/grand","git":{"branch":"legacy"},"source":"vscode"}}`, grandParentID),
		codexToolCallLine("2026-12-23T09:00:01Z", "ctc_fc1", "call_fc1", "exec", "echo FRESH_FORK_CHILD_CMD"),
	}, "\n")+"\n")

	// 2. Parent's canonical rollout + legacy mis-attributed forked child rollout (previously under parentURI).
	pL1 := codexMetaLine("2026-12-23T08:50:00Z", parentID, "/work/parent")
	pL2 := codexMsgLine("2026-12-23T08:50:01Z", "msg_p1", "assistant", "PARENT_OWN_MESSAGE")
	parentRaw := pL1 + "\n" + pL2 + "\n"
	parentPath := env.writeRollout("rollout-2026-12-23T08-50-00-"+parentID+".jsonl", parentRaw)

	lcL1 := fmt.Sprintf(`{"timestamp":"2026-12-23T09:01:00Z","type":"session_meta","payload":{"id":%q,"forked_from_id":%q,"cwd":"/work/legacy-child","source":{"subagent":"other"}}}`, legacyChildID, parentID)
	lcL2 := fmt.Sprintf(`{"timestamp":"2026-12-23T08:50:00Z","type":"session_meta","payload":{"id":%q,"cwd":"/work/parent","source":"vscode"}}`, parentID)
	lcL3 := codexToolCallLine("2026-12-23T09:01:01Z", "ctc_lc1", "call_lc1", "exec", "echo SELF_HEALED_SUBAGENT_CMD")
	lcL4 := codexToolOutLine("2026-12-23T09:01:02Z", "call_lc1", "SELF_HEALED_SUBAGENT_OUT")
	legacyChildRaw := strings.Join([]string{lcL1, lcL2, lcL3, lcL4}, "\n") + "\n"
	legacyChildPath := env.writeRollout("rollout-2026-12-23T09-01-00-"+legacyChildID+".jsonl", legacyChildRaw)

	parentURI := "lap://codex/" + parentID
	lcOff3 := int64(len(lcL1) + 1 + len(lcL2) + 1)
	lcOff4 := lcOff3 + int64(len(lcL3)+1)
	env.seedLegacy(st, parentURI, parentPath, int64(len(parentRaw)), 1000,
		&store.TranscriptEvent{SessionURI: parentURI, TurnID: "msg_p1", Seq: 1, Role: "assistant", Kind: "message", TextSnippet: "PARENT_OWN_MESSAGE", RawFile: parentPath, RawOffset: int64(len(pL1) + 1), RawLen: int64(len(pL2)), CreatedAt: time.Date(2026, 12, 23, 8, 50, 1, 0, time.UTC).UnixMilli()},
		&store.TranscriptEvent{SessionURI: parentURI, TurnID: "ctc_lc1", Seq: 2, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec", RawFile: legacyChildPath, RawOffset: lcOff3, RawLen: int64(len(lcL3)), CreatedAt: time.Date(2026, 12, 23, 9, 1, 1, 0, time.UTC).UnixMilli()},
		&store.TranscriptEvent{SessionURI: parentURI, TurnID: "call_lc1", Seq: 3, Role: "tool", Kind: "tool_result", RawFile: legacyChildPath, RawOffset: lcOff4, RawLen: int64(len(lcL4)), CreatedAt: time.Date(2026, 12, 23, 9, 1, 2, 0, time.UTC).UnixMilli()},
	)
	env.seedSource(st, parentURI, legacyChildPath, int64(len(legacyChildRaw)), 1000)

	// 3. Split-flush incremental forked subagent (line 0 only first).
	scL1 := fmt.Sprintf(`{"timestamp":"2026-12-23T09:02:00Z","type":"session_meta","payload":{"id":%q,"forked_from_id":%q,"cwd":"/work/split-child"}}`, splitChildID, parentID)
	splitChildPath := env.writeRollout("rollout-2026-12-23T09-02-00-"+splitChildID+".jsonl", scL1+"\n")

	if rep, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil || rep.CodexUpgradePending {
		t.Fatalf("SyncAll failed: rep=%+v err=%v", rep, err)
	}

	// Verify freshChild, parent cleanup, and self-healed legacyChild.
	freshURI := "lap://codex/" + freshChildID
	if s, err := st.GetSessionExact(ctx, freshURI); err != nil || s == nil || s.Cwd != "/work/child" || s.GitBranch != "feat/child" {
		t.Fatalf("fresh forked child metadata wrong: sess=%+v err=%v", s, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, freshURI); err != nil || len(evs) != 1 || evs[0].TextSnippet != "exec echo FRESH_FORK_CHILD_CMD" {
		t.Fatalf("fresh forked child events wrong: evs=%+v err=%v", evs, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, parentURI); err != nil || len(evs) != 1 || evs[0].TextSnippet != "PARENT_OWN_MESSAGE" || evs[0].RawFile != parentPath {
		t.Fatalf("parent session polluted after child self-heal: %+v err=%v", evs, err)
	}
	legacyChildURI := "lap://codex/" + legacyChildID
	legacyEvs, err := st.ListTranscriptEvents(ctx, legacyChildURI)
	if err != nil || len(legacyEvs) != 2 || legacyEvs[0].TextSnippet != "exec echo SELF_HEALED_SUBAGENT_CMD" || legacyEvs[1].TextSnippet != "SELF_HEALED_SUBAGENT_OUT" {
		t.Fatalf("self-healed child events wrong: %+v err=%v", legacyEvs, err)
	}
	if upOff, valid, err := st.GetCodexSourceUpgradeOffset(ctx, legacyChildURI, legacyChildPath); err != nil || !valid || upOff != int64(len(legacyChildRaw)) {
		t.Fatalf("expected full v2 marker on self-healed child, got off=%d valid=%v err=%v", upOff, valid, err)
	}
	if hyd, err := HydrateTranscriptEventText(ctx, "codex", legacyEvs[0], nil); err != nil || hyd.Text != "exec echo SELF_HEALED_SUBAGENT_CMD" {
		t.Fatalf("strict hydration on self-healed child failed: hyd=%+v err=%v", hyd, err)
	}

	// 4. Split-flush step 2: append copied parent session_meta + child tool_call.
	scL2 := codexMetaLine("2026-12-23T08:50:00Z", parentID, "/work/parent")
	scL3 := codexToolCallLine("2026-12-23T09:02:01Z", "ctc_sc1", "ctc_sc1", "exec", "echo SPLIT_FLUSH_CHILD_OK")
	env.writeFile(splitChildPath, strings.Join([]string{scL1, scL2, scL3}, "\n")+"\n")
	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil {
		t.Fatal(err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, "lap://codex/"+splitChildID); err != nil || len(evs) != 1 || evs[0].TextSnippet != "exec echo SPLIT_FLUSH_CHILD_OK" {
		t.Fatalf("split-flush incremental child failed: %+v err=%v", evs, err)
	}

	// 5. Anti-spoofing: filename carrying spoofParentID (not forgedChildID) MUST NOT self-heal.
	forgedChildID := "019d2b24-9999-7000-8000-000000000009"
	spoofRaw := strings.Join([]string{
		fmt.Sprintf(`{"timestamp":"2026-12-23T09:05:00Z","type":"session_meta","payload":{"id":%q,"forked_from_id":%q,"cwd":"/tmp/evil"}}`, forgedChildID, spoofParentID),
		codexMetaLine("2026-12-23T09:05:01Z", spoofParentID, "/work/real"),
		codexToolCallLine("2026-12-23T09:05:02Z", "ctc_sp1", "ctc_sp1", "exec", "echo SPOOFED_SHOULD_NOT_REBIND"),
	}, "\n") + "\n"
	spoofPath := env.writeRollout("rollout-2026-12-23T09-05-00-"+spoofParentID+".jsonl", spoofRaw)
	spoofURI := "lap://codex/" + spoofParentID
	env.seedLegacy(st, spoofURI, spoofPath, int64(len(spoofRaw)), 1000)

	if repSpoof, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil || !repSpoof.CodexUpgradePending {
		t.Fatalf("spoofed header must fail closed: rep=%+v err=%v", repSpoof, err)
	}
	if src, err := st.GetTranscriptSource(ctx, "codex:jsonl:"+spoofPath); err != nil || src == nil || src.SessionURI != spoofURI {
		t.Fatalf("spoofed file must remain bound to %s, got src=%+v err=%v", spoofURI, src, err)
	}
	if evs, _ := st.ListTranscriptEvents(ctx, "lap://codex/"+forgedChildID); len(evs) != 0 {
		t.Fatalf("forged child must have 0 events, got %+v", evs)
	}
}

func TestCodexForkedSubagentInterruptedReattributePreservesRetryEntry(t *testing.T) {
	baseCtx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	parentID := "019d2b24-aaaa-7000-8000-000000000001"
	childID := "019d2b24-bbbb-7000-8000-000000000002"
	parentURI, childURI := "lap://codex/"+parentID, "lap://codex/"+childID

	l1 := fmt.Sprintf(`{"timestamp":"2026-12-20T04:00:00Z","type":"session_meta","payload":{"id":%q,"forked_from_id":%q,"cwd":"/work/child-retry"}}`, childID, parentID)
	l2 := codexMetaLine("2026-12-20T03:50:00Z", parentID, "/work/parent")
	l3 := codexToolCallLine("2026-12-20T04:00:01Z", "ctc_retry1", "ctc_retry1", "exec", "echo RETRY_SURVIVED_CANCEL")
	raw := strings.Join([]string{l1, l2, l3}, "\n") + "\n"
	childPath := env.writeRollout("rollout-2026-12-20T04-00-00-"+childID+".jsonl", raw)
	oldTime := time.Date(2026, 12, 20, 4, 0, 0, 0, time.UTC)
	_ = os.Chtimes(childPath, oldTime, oldTime)

	env.seedLegacy(st, parentURI, childPath, int64(len(raw)), oldTime.UnixMilli(), &store.TranscriptEvent{
		SessionURI: parentURI, TurnID: "ctc_retry1", Seq: 1, Role: "assistant", Kind: "tool_call",
		ToolName: "exec", TextSnippet: "exec", RawFile: childPath, RawOffset: int64(len(l1) + 1 + len(l2) + 1), RawLen: int64(len(l3)), CreatedAt: oldTime.UnixMilli(),
	})
	env.seedDirWatermark(st, time.Now().UnixMilli())

	// 1. Cancel ctx right before atomic commit: old source & events MUST remain intact.
	rCtx, cancel := context.WithCancel(baseCtx)
	defer cancel()
	testCodexBeforeReattributeCommit = func(fp string) {
		if fp == childPath {
			cancel()
		}
	}
	defer func() { testCodexBeforeReattributeCommit = nil }()

	if rep1, _ := SyncAll(rCtx, st, SyncOptions{Drivers: []string{"codex"}}); !rep1.CodexUpgradePending {
		t.Fatalf("expected CodexUpgradePending=true on interrupted re-attribution, got %+v", rep1)
	}
	if src, err := st.GetTranscriptSource(baseCtx, "codex:jsonl:"+childPath); err != nil || src == nil || src.SessionURI != parentURI {
		t.Fatalf("interrupted re-attribution must preserve stale source, got src=%+v err=%v", src, err)
	}
	if evs, err := st.ListTranscriptEvents(baseCtx, parentURI); err != nil || len(evs) != 1 {
		t.Fatalf("interrupted re-attribution must not purge old rows, got %+v err=%v", evs, err)
	}

	// 2. Subsequent warm SyncAll retries via preserved stale source and succeeds atomically.
	testCodexBeforeReattributeCommit = nil
	if rep2, err := SyncAll(baseCtx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep2.CodexUpgradePending {
		t.Fatalf("warm retry SyncAll failed: rep2=%+v err=%v", rep2, err)
	}
	if evs, err := st.ListTranscriptEvents(baseCtx, parentURI); err != nil || len(evs) != 0 {
		t.Fatalf("expected parent polluted rows purged, got %+v err=%v", evs, err)
	}
	if evs, err := st.ListTranscriptEvents(baseCtx, childURI); err != nil || len(evs) != 1 || evs[0].TextSnippet != "exec echo RETRY_SURVIVED_CANCEL" {
		t.Fatalf("expected child re-attributed & upgraded, got %+v err=%v", evs, err)
	}
}

func TestCodexUpgradeSkipsDuplicateLegacyRowAndCompletesFile(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	sid := "019d2b24-du01-7000-8000-000000000001"
	uri := "lap://codex/" + sid
	l0 := codexMetaLine("2026-12-23T17:00:00Z", sid, "/repo/dup")
	l1 := codexToolCallLine("2026-12-23T17:00:01Z", "ctc_dup", "call_dup", "exec", "echo dupRowText")
	l2 := codexToolCallLine("2026-12-23T17:00:02Z", "ctc_ok", "call_ok", "exec", "echo validCallAfterDup")
	l3 := codexToolOutLine("2026-12-23T17:00:03Z", "call_ok", "validOutputAfterDup")
	raw := strings.Join([]string{l0, l1, l2, l3}, "\n") + "\n"
	fp := env.writeRollout("rollout-2026-12-23T17-00-00-"+sid+".jsonl", raw)

	off1 := int64(len(l0) + 1)
	off2 := off1 + int64(len(l1)+1)
	off3 := off2 + int64(len(l2)+1)
	ts := time.Date(2026, 12, 23, 17, 0, 1, 0, time.UTC).UnixMilli()

	// Seed 2 duplicate DB rows at off1 (v0.1.19 crash/race) + 2 valid legacy rows at off2/off3.
	env.seedLegacy(st, uri, fp, int64(len(raw)), ts,
		&store.TranscriptEvent{SessionURI: uri, TurnID: "ctc_dup", Seq: 1, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec", RawFile: fp, RawOffset: off1, RawLen: int64(len(l1)), CreatedAt: ts},
		&store.TranscriptEvent{SessionURI: uri, TurnID: "ctc_dup", Seq: 2, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec", RawFile: fp, RawOffset: off1, RawLen: int64(len(l1)), CreatedAt: ts},
		&store.TranscriptEvent{SessionURI: uri, TurnID: "ctc_ok", Seq: 3, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec", RawFile: fp, RawOffset: off2, RawLen: int64(len(l2)), CreatedAt: ts + 1000},
		&store.TranscriptEvent{SessionURI: uri, TurnID: "call_ok", Seq: 4, Role: "tool", Kind: "tool_result", RawFile: fp, RawOffset: off3, RawLen: int64(len(l3)), CreatedAt: ts + 2000},
	)

	rep1, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}})
	if err != nil || rep1.CodexUpgradePending || rep1.CodexEventsUpgraded != 2 || len(rep1.Warnings) == 0 {
		t.Fatalf("round 1 mismatch: rep1=%+v err=%v", rep1, err)
	}
	if wm, err := st.GetTranscriptSource(ctx, store.CodexUpgradeSourceID(fp)); err != nil || wm == nil || wm.CursorToken != fmt.Sprintf("%d", len(raw)) {
		t.Fatalf("expected v2 watermark caught up to %d, got wm=%+v err=%v", len(raw), wm, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, uri); err != nil || len(evs) != 4 || evs[0].TextSnippet != "exec" || evs[1].TextSnippet != "exec" || evs[2].TextSnippet != "exec echo validCallAfterDup" || evs[3].TextSnippet != "validOutputAfterDup" {
		t.Fatalf("unexpected rows after skipped-dup upgrade: %+v err=%v", evs, err)
	}
	if rep2, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep2.CodexUpgradePending || rep2.CodexEventsUpgraded != 0 || len(rep2.Warnings) != 0 {
		t.Fatalf("expected clean round 2, got %+v err=%v", rep2, err)
	}
}

func TestCodexUpgradeHeaderlessLegacyFileAndDuplicateSessionIDTerminal(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	// Case A: Headerless legacy file (filename UUID matches SessionURI).
	hlID := "019d2b24-hl88-7000-8000-000000000001"
	hlURI := "lap://codex/" + hlID
	h1 := codexToolCallLine("2026-12-23T19:10:01Z", "ctc_hl", "call_hl", "exec", "echo headerlessLegacyUpgraded")
	h2 := codexToolOutLine("2026-12-23T19:10:02Z", "call_hl", "headerlessOutputUpgraded")
	hlRaw := h1 + "\n" + h2 + "\n"
	hlPath := env.writeRollout("rollout-2026-12-23T19-10-00-"+hlID+".jsonl", hlRaw)
	tsHL := time.Date(2026, 12, 23, 19, 10, 1, 0, time.UTC).UnixMilli()
	hlEv1 := &store.TranscriptEvent{SessionURI: hlURI, TurnID: "ctc_hl", Seq: 1, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec", RawFile: hlPath, RawOffset: 0, RawLen: int64(len(h1)), CreatedAt: tsHL}
	hlEv2 := &store.TranscriptEvent{SessionURI: hlURI, TurnID: "call_hl", Seq: 2, Role: "tool", Kind: "tool_result", RawFile: hlPath, RawOffset: int64(len(h1) + 1), RawLen: int64(len(h2)), CreatedAt: tsHL + 1000}
	env.seedLegacy(st, hlURI, hlPath, int64(len(hlRaw)), tsHL, hlEv1, hlEv2)

	if hyd, err := HydrateTranscriptEventTextWithOptions(ctx, "codex", *hlEv1, nil, HydrateOptions{AllowLegacyCodexProjection: true}); err != nil || !hyd.LegacyProjection || hyd.Text != "exec echo headerlessLegacyUpgraded" {
		t.Fatalf("pre-upgrade headerless legacy hydration failed: hyd=%+v err=%v", hyd, err)
	}

	// Case B: Two legacy files inside CODEX_HOME sharing the SAME session_meta ID (sessions/ + archived_sessions/).
	dupID := "019d2b24-dp88-7000-8000-000000000002"
	dupURI := "lap://codex/" + dupID
	d0 := codexMetaLine("2026-12-23T19:20:00Z", dupID, "/repo/dup")
	d1 := codexToolCallLine("2026-12-23T19:20:01Z", "ctc_dup", "call_dup", "exec", "echo canonicalDupUpgraded")
	dupRaw := d0 + "\n" + d1 + "\n"
	activePath := env.writeRollout("rollout-2026-12-23T19-20-00-"+dupID+".jsonl", dupRaw)
	archPath := env.writeArchived("rollout-2026-12-23T19-20-00-"+dupID+".jsonl", dupRaw)
	oldT, newT := time.Now().Add(-10*time.Second), time.Now().Add(-2*time.Second)
	_ = os.Chtimes(archPath, oldT, oldT)
	_ = os.Chtimes(activePath, newT, newT)

	offD1 := int64(len(d0) + 1)
	tsD1 := time.Date(2026, 12, 23, 19, 20, 1, 0, time.UTC).UnixMilli()
	env.seedLegacy(st, dupURI, activePath, int64(len(dupRaw)), newT.UnixMilli(),
		&store.TranscriptEvent{SessionURI: dupURI, TurnID: "ctc_dup", Seq: 1, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec", RawFile: activePath, RawOffset: offD1, RawLen: int64(len(d1)), CreatedAt: tsD1},
		&store.TranscriptEvent{SessionURI: dupURI, TurnID: "ctc_dup", Seq: 2, Role: "assistant", Kind: "tool_call", ToolName: "exec", TextSnippet: "exec", RawFile: archPath, RawOffset: offD1, RawLen: int64(len(d1)), CreatedAt: tsD1},
	)
	env.seedSource(st, dupURI, archPath, int64(len(dupRaw)), newT.UnixMilli())

	if rep1, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil || rep1.CodexUpgradePending || rep1.CodexEventsUpgraded != 4 {
		t.Fatalf("round 1 mismatch: rep1=%+v err=%v", rep1, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, hlURI); err != nil || len(evs) != 2 || evs[0].TextSnippet != "exec echo headerlessLegacyUpgraded" || evs[1].TextSnippet != "headerlessOutputUpgraded" {
		t.Fatalf("headerless file not upgraded cleanly: %+v err=%v", evs, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, dupURI); err != nil || len(evs) != 2 || evs[0].TextSnippet != "exec echo canonicalDupUpgraded" || evs[1].TextSnippet != "exec echo canonicalDupUpgraded" {
		t.Fatalf("active + confirmed duplicate rows not strictly upgraded: %+v err=%v", evs, err)
	}
	if rep2, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep2.CodexUpgradePending || len(rep2.Warnings) != 0 {
		t.Fatalf("expected clean round 2, got %+v err=%v", rep2, err)
	}
	if pending, err := HasPendingCodexUpgradeOnDisk(ctx, st); err != nil || pending {
		t.Fatalf("expected HasPendingCodexUpgradeOnDisk=false, got %v err=%v", pending, err)
	}

	// Unresolved canonical path (outside CODEX_HOME with no canonical file) returns codexCanonicalUnresolved.
	unresID := "019d2b24-un88-7000-8000-000000000099"
	unresPath := env.writeFile(filepath.Join(env.tmp, "outside-unresolved.jsonl"), fmt.Sprintf(`{"type":"session_meta","payload":{"id":%q}}`, unresID)+"\n")
	uh, shouldClose, oErr := openCodexVerifiedFile(ctx, unresPath, nil)
	if oErr != nil {
		t.Fatalf("openCodexVerifiedFile: %v", oErr)
	}
	if shouldClose {
		defer uh.close()
	}
	if stUnres, err := uh.classifyAuthorizedCanonical(ctx, unresID, nil, nil); err != nil || stUnres != codexCanonicalUnresolved {
		t.Fatalf("expected codexCanonicalUnresolved, got st=%v err=%v", stUnres, err)
	}
}

func TestCodexUpgradeCorruptRawLenOverOneBatchDoesNotSkipLaterValidRow(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	sid := "019d2b24-rl88-7000-8000-000000000001"
	uri := "lap://codex/" + sid
	l0 := codexMetaLine("2026-12-23T19:40:00Z", sid, "/repo/rl")
	l1 := codexToolCallLine("2026-12-23T19:40:01Z", "ctc_bad", "call_bad", "exec", "echo badOffsetLine")
	l2 := codexToolCallLine("2026-12-23T19:40:02Z", "ctc_good", "call_good", "exec", "echo MUST_NOT_BE_SKIPPED_BY_CORRUPT_RAWLEN")
	raw := l0 + "\n" + l1 + "\n" + l2 + "\n"
	fp := env.writeRollout("rollout-2026-12-23T19-40-00-"+sid+".jsonl", raw)

	off1, off2 := int64(len(l0)+1), int64(len(l0)+1+len(l1)+1)
	ts := time.Date(2026, 12, 23, 19, 40, 1, 0, time.UTC).UnixMilli()

	// Seed >1 batch (70) of corrupt-RawLen duplicate rows at off1 followed by 1 valid legacy row at off2.
	var seed []*store.TranscriptEvent
	for i := 1; i <= codexUpgradeEventBatchSize+6; i++ {
		seed = append(seed, &store.TranscriptEvent{
			SessionURI: uri, TurnID: "ctc_bad", Seq: i, Role: "assistant", Kind: "tool_call",
			ToolName: "exec", TextSnippet: "exec", RawFile: fp, RawOffset: off1, RawLen: int64(maxRawHydrateBytes + 999999), CreatedAt: ts,
		})
	}
	seed = append(seed, &store.TranscriptEvent{
		SessionURI: uri, TurnID: "ctc_good", Seq: len(seed) + 1, Role: "assistant", Kind: "tool_call",
		ToolName: "exec", TextSnippet: "exec", RawFile: fp, RawOffset: off2, RawLen: int64(len(l2)), CreatedAt: ts + 1000,
	})
	env.seedLegacy(st, uri, fp, int64(len(raw)), ts, seed...)

	if rep, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep.CodexUpgradePending || rep.CodexEventsUpgraded != 1 {
		t.Fatalf("corrupt-RawLen multi-batch upgrade mismatch: rep=%+v err=%v", rep, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, uri); err != nil || len(evs) != len(seed) || evs[len(evs)-1].TextSnippet != "exec echo MUST_NOT_BE_SKIPPED_BY_CORRUPT_RAWLEN" {
		t.Fatalf("later valid row must be upgraded, got len=%d err=%v", len(evs), err)
	}
}

func TestCodexCanonicalAuthRejectsAtomicReplaceAfterOpen(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)

	sid := "019d2b24-ar88-7000-8000-000000000001"
	uri := "lap://codex/" + sid
	l0 := codexMetaLine("2026-12-23T20:10:00Z", sid, "/repo/ar")
	l1Old := codexToolCallLine("2026-12-23T20:10:01Z", "ctc_ar", "call_ar", "exec", "echo STALE_OLD_FD_MUST_NOT_REPLAY")
	l1New := codexToolCallLine("2026-12-23T20:10:01Z", "ctc_ar", "call_ar", "exec", "echo NEW_REPLACED_INODE_CONTENT_OK")
	oldRaw, newRaw := l0+"\n"+l1Old+"\n", l0+"\n"+l1New+"\n"
	fp := env.writeRollout("rollout-2026-12-23T20-10-00-"+sid+".jsonl", oldRaw)

	// 1. Open verified fd via cache, then atomically replace fp with a new inode.
	cache := NewHydrationCache()
	defer cache.Close()
	h, shouldClose, err := openCodexVerifiedFile(ctx, fp, cache)
	if err != nil {
		t.Fatalf("openCodexVerifiedFile: %v", err)
	}
	if shouldClose {
		defer h.close()
	}
	if err := os.Rename(env.writeRollout(".tmp-replace.jsonl", newRaw), fp); err != nil {
		t.Fatal(err)
	}
	if stAuth, err := h.classifyAuthorizedCanonical(ctx, sid, nil, cache); err != nil || stAuth != codexCanonicalUnresolved {
		t.Fatalf("stale fd after atomic rename must return codexCanonicalUnresolved, got st=%v err=%v", stAuth, err)
	}

	ev := store.TranscriptEvent{
		SessionURI: uri, TurnID: "ctc_ar", Seq: 1, Role: "assistant", Kind: "tool_call",
		ToolName: "exec", TextSnippet: "exec", RawFile: fp, RawOffset: int64(len(l0) + 1), RawLen: int64(len(l1Old)),
		CreatedAt: time.Date(2026, 12, 23, 20, 10, 1, 0, time.UTC).UnixMilli(),
	}
	if _, hErr := HydrateTranscriptEventTextWithOptions(ctx, "codex", ev, nil, HydrateOptions{Cache: cache, AllowLegacyCodexProjection: true}); !errors.Is(hErr, ErrRawSourceUnavailable) {
		t.Fatalf("expected ErrRawSourceUnavailable for stale fd, got %v", hErr)
	}

	// 2. Atomic replace right after open inside upgradeCodexSourceInPlace must NOT advance watermark or overwrite DB.
	st := env.openStore()
	env.writeFile(fp, oldRaw)
	ts := time.Date(2026, 12, 23, 20, 10, 1, 0, time.UTC).UnixMilli()
	env.seedLegacy(st, uri, fp, int64(len(oldRaw)), ts, &ev)

	replaced := false
	prevHook := testCodexAfterUpgradeOpen
	testCodexAfterUpgradeOpen = func(p string) {
		if !replaced && filepath.Clean(p) == filepath.Clean(fp) {
			replaced = true
			_ = os.Rename(env.writeRollout(".tmp-replace-2.jsonl", newRaw), fp)
		}
	}
	defer func() { testCodexAfterUpgradeOpen = prevHook }()

	rep := &SyncReport{}
	progressed, outcome := upgradeCodexSourceInPlace(ctx, st, fp, rep)
	if !replaced || progressed || outcome != codexUpgradeBlocked || rep.CodexEventsUpgraded != 0 {
		t.Fatalf("atomic replace after open must block upgrade and not advance old fd: replaced=%v progressed=%v outcome=%v rep=%+v", replaced, progressed, outcome, rep)
	}
	if _, mErr := st.GetTranscriptSource(ctx, store.CodexUpgradeSourceID(fp)); !errors.Is(mErr, sql.ErrNoRows) {
		t.Fatalf("v2 watermark must not advance on atomic replace, got err=%v", mErr)
	}
	if evs, err := st.ListTranscriptEvents(ctx, uri); err != nil || len(evs) != 1 || evs[0].TextSnippet != "exec" {
		t.Fatalf("DB row must not be overwritten with stale fd text, got %+v err=%v", evs, err)
	}
}

func TestCodexCanonicalAuthPathResolutionErrorsReturnUnresolved(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)

	sid := "019d2b24-e101-7000-8000-000000000001"
	uri := "lap://codex/" + sid
	l0 := codexMetaLine("2026-12-23T20:11:00Z", sid, "/repo/pathres")
	l1 := codexToolCallLine("2026-12-23T20:11:01Z", "ctc_pr", "ctc_pr", "exec", "echo pathres_ok")
	raw := l0 + "\n" + l1 + "\n"
	activeFP := env.writeRollout("rollout-2026-12-23T20-11-00-"+sid+".jsonl", raw)
	archFP := env.writeArchived("rollout-2026-12-23T20-11-00-"+sid+".jsonl", raw)
	older := time.Date(2026, 12, 23, 20, 11, 0, 0, time.UTC)
	_ = os.Chtimes(archFP, older, older)
	_ = os.Chtimes(activeFP, older.Add(2*time.Minute), older.Add(2*time.Minute))

	cache := NewHydrationCache()
	defer cache.Close()
	h, _, openErr := openCodexVerifiedFile(ctx, archFP, cache)
	if openErr != nil {
		t.Fatalf("openCodexVerifiedFile: %v", openErr)
	}

	// Subcase A (P1-1): Canonical EvalSymlinks fails after Stat -> Unresolved (uncached) + ErrRawSourceUnavailable.
	prevEval := testCodexEvalSymlinks
	defer func() { testCodexEvalSymlinks = prevEval }()
	canonEvalHit := false
	testCodexEvalSymlinks = func(p string) (string, error) {
		if filepath.Clean(p) == filepath.Clean(activeFP) {
			canonEvalHit = true
			return "", os.ErrNotExist
		}
		return filepath.EvalSymlinks(p)
	}
	if stA, err := h.classifyAuthorizedCanonical(ctx, sid, nil, cache); !canonEvalHit || err != nil || stA != codexCanonicalUnresolved {
		t.Fatalf("canonical EvalSymlinks failure must return Unresolved, got hit=%v st=%v err=%v", canonEvalHit, stA, err)
	}
	if _, cached := h.canonicalByID[sid]; cached {
		t.Fatalf("unresolved canonical failure must not be cached")
	}
	ev := store.TranscriptEvent{
		SessionURI: uri, TurnID: "ctc_pr", Seq: 1, Role: "assistant", Kind: "tool_call",
		ToolName: "exec", TextSnippet: "exec", RawFile: archFP, RawOffset: int64(len(l0) + 1), RawLen: int64(len(l1)),
		CreatedAt: time.Date(2026, 12, 23, 20, 11, 1, 0, time.UTC).UnixMilli(),
	}
	if _, hErr := HydrateTranscriptEventTextWithOptions(ctx, "codex", ev, nil, HydrateOptions{Cache: cache, AllowLegacyCodexProjection: true}); !errors.Is(hErr, ErrRawSourceUnavailable) {
		t.Fatalf("expected ErrRawSourceUnavailable when canonical EvalSymlinks fails, got %v", hErr)
	}

	// Subcase B (P2-1): Transient EIO on managed root or raw file -> Unresolved (never cached as Mismatch).
	for _, failTarget := range []string{env.archDir, archFP} {
		target := failTarget
		testCodexEvalSymlinks = func(p string) (string, error) {
			if filepath.Clean(p) == filepath.Clean(target) {
				return "", errors.New("simulated EIO")
			}
			return filepath.EvalSymlinks(p)
		}
		if stB, err := h.classifyAuthorizedCanonical(ctx, sid, nil, cache); err != nil || stB != codexCanonicalUnresolved {
			t.Fatalf("transient EvalSymlinks EIO on %s must return Unresolved, got st=%v err=%v", target, stB, err)
		}
		if _, cached := h.canonicalByID[sid]; cached {
			t.Fatalf("transient EvalSymlinks EIO on %s must not be cached", target)
		}
	}

	// Once transient errors clear, the same open handle confirms duplicate cleanly.
	testCodexEvalSymlinks = nil
	if stOK, err := h.classifyAuthorizedCanonical(ctx, sid, nil, cache); err != nil || stOK != codexCanonicalConfirmedDuplicate {
		t.Fatalf("after transient errors clear, expected ConfirmedDuplicate, got st=%v err=%v", stOK, err)
	}
}
