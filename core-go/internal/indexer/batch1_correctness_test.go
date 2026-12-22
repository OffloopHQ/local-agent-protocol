package indexer

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func writeTestJSONL(t *testing.T, path string, lines []map[string]any) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	for _, rec := range lines {
		b, err := json.Marshal(rec)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if _, err := f.Write(append(b, '\n')); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
}

func appendTestJSONL(t *testing.T, path string, lines []map[string]any) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open append %s: %v", path, err)
	}
	defer f.Close()
	for _, rec := range lines {
		b, err := json.Marshal(rec)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if _, err := f.Write(append(b, '\n')); err != nil {
			t.Fatalf("write append: %v", err)
		}
	}
}

func TestAntigravity14DayRetentionUnitBoundaryFullScanAndExplicitRead(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	agyRoot := filepath.Join(tmp, "gemini")
	lapHome := filepath.Join(tmp, "lap")
	t.Setenv("HOME", tmp)
	t.Setenv("LAP_HOME", lapHome)
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyRoot)
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "empty-codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "empty-claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "empty-claude-as"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "empty-gemini"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "empty-opencode"))

	recentID := "agy-recent-2d"
	oldID := "agy-old-25d"
	recentPath := filepath.Join(agyRoot, "antigravity-cli", "brain", recentID, ".system_generated", "logs", "transcript.jsonl")
	oldPath := filepath.Join(agyRoot, "antigravity-cli", "brain", oldID, ".system_generated", "logs", "transcript.jsonl")

	recentTime := time.Now().Add(-48 * time.Hour)
	oldTime := time.Now().Add(-25 * 24 * time.Hour)

	writeTestJSONL(t, recentPath, []map[string]any{
		{"type": "USER_INPUT", "created_at": recentTime.UTC().Format(time.RFC3339), "content": "RecentEventMarker2d"},
	})
	writeTestJSONL(t, oldPath, []map[string]any{
		{"type": "USER_INPUT", "created_at": oldTime.UTC().Format(time.RFC3339), "content": "OldEventMarker25d"},
	})
	if err := os.Chtimes(recentPath, recentTime, recentTime); err != nil {
		t.Fatalf("chtimes recent: %v", err)
	}
	if err := os.Chtimes(oldPath, oldTime, oldTime); err != nil {
		t.Fatalf("chtimes old: %v", err)
	}

	// 1. Default SyncAll (FullScan=false) must index only the 2-day session and skip the 25-day transcript.
	db1 := filepath.Join(lapHome, "state1.db")
	st1, err := store.Open(ctx, db1)
	if err != nil {
		t.Fatalf("open db1: %v", err)
	}
	defer st1.Close()

	if _, err := SyncAll(ctx, st1, SyncOptions{IncludeCloud: false}); err != nil {
		t.Fatalf("SyncAll default: %v", err)
	}

	recentEvs, err := st1.ListTranscriptEvents(ctx, "lap://antigravity/"+recentID)
	if err != nil || len(recentEvs) != 1 {
		t.Fatalf("expected 1 event for recent session, err=%v len=%d", err, len(recentEvs))
	}
	oldEvs, err := st1.ListTranscriptEvents(ctx, "lap://antigravity/"+oldID)
	if err != nil || len(oldEvs) != 0 {
		t.Fatalf("expected 0 events for >14d session on default SyncAll, err=%v len=%d", err, len(oldEvs))
	}
	// Session metadata must still exist so explicit lookup/read works on demand.
	if sess, gErr := st1.GetSession(ctx, "lap://antigravity/"+oldID); gErr != nil || sess == nil {
		t.Fatalf("expected session metadata for >14d session, err=%v", gErr)
	}

	// 2. Explicit EnsureSessionIndexed on the >14d session indexes it on demand.
	if err := EnsureSessionIndexed(ctx, st1, "lap://antigravity/"+oldID); err != nil {
		t.Fatalf("EnsureSessionIndexed >14d: %v", err)
	}
	oldEvsAfter, err := st1.ListTranscriptEvents(ctx, "lap://antigravity/"+oldID)
	if err != nil || len(oldEvsAfter) != 1 || oldEvsAfter[0].TextSnippet != "OldEventMarker25d" {
		t.Fatalf("expected explicit >14d indexing to succeed, err=%v evs=%+v", err, oldEvsAfter)
	}

	// 3. FullScan=true on a fresh DB indexes both recent and >14d sessions.
	db2 := filepath.Join(lapHome, "state2.db")
	st2, err := store.Open(ctx, db2)
	if err != nil {
		t.Fatalf("open db2: %v", err)
	}
	defer st2.Close()

	if _, err := SyncAll(ctx, st2, SyncOptions{IncludeCloud: false, FullScan: true}); err != nil {
		t.Fatalf("SyncAll FullScan: %v", err)
	}
	fullOldEvs, err := st2.ListTranscriptEvents(ctx, "lap://antigravity/"+oldID)
	if err != nil || len(fullOldEvs) != 1 {
		t.Fatalf("expected FullScan to index >14d session, err=%v len=%d", err, len(fullOldEvs))
	}
}

func TestCodexAndAntigravityCommitTranscriptDeltaRollbackAndRetry(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "lap", "state.db")
	t.Setenv("HOME", tmp)
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("CODEX_HOME", filepath.Join(tmp, ".codex"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, ".gemini"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")

	codexID := "c0de1111-2222-3333-4444-555555555555"
	codexPath := filepath.Join(tmp, ".codex", "sessions", "2026", "12", "22", "rollout-2026-12-22T10-00-00-"+codexID+".jsonl")
	codexURI := "lap://codex/" + codexID
	writeTestJSONL(t, codexPath, []map[string]any{
		{"timestamp": "2026-12-22T10:00:00Z", "type": "session_meta", "payload": map[string]any{"id": codexID, "cwd": "/tmp/r"}},
		{"timestamp": "2026-12-22T10:00:01Z", "type": "response_item", "payload": map[string]any{"type": "message", "role": "user", "content": []any{map[string]any{"type": "input_text", "text": "CodexInitialToken"}}}},
	})

	agyID := "agy-atomic-001"
	agyPath := filepath.Join(tmp, ".gemini", "antigravity-cli", "brain", agyID, ".system_generated", "logs", "transcript.jsonl")
	agyURI := "lap://antigravity/" + agyID
	writeTestJSONL(t, agyPath, []map[string]any{
		{"type": "USER_INPUT", "created_at": "2026-12-22T10:00:01Z", "content": "AgyInitialToken"},
	})

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	// Initial clean sync.
	if _, err := SyncAll(ctx, st, SyncOptions{IncludeCloud: false}); err != nil {
		t.Fatalf("initial SyncAll: %v", err)
	}
	codexSrcBefore, err := st.GetTranscriptSource(ctx, "codex:jsonl:"+codexPath)
	if err != nil || codexSrcBefore == nil {
		t.Fatalf("missing codex source: %v", err)
	}
	agySrcBefore, err := st.GetTranscriptSource(ctx, "antigravity:jsonl:"+agyPath)
	if err != nil || agySrcBefore == nil {
		t.Fatalf("missing agy source: %v", err)
	}

	// Append one new event to each file.
	appendTestJSONL(t, codexPath, []map[string]any{
		{"timestamp": "2026-12-22T10:01:00Z", "type": "response_item", "payload": map[string]any{"type": "message", "role": "assistant", "content": []any{map[string]any{"type": "output_text", "text": "CodexAppendedAfterFail"}}}},
	})
	appendTestJSONL(t, agyPath, []map[string]any{
		{"type": "PLANNER_RESPONSE", "created_at": "2026-12-22T10:01:00Z", "content": "AgyAppendedAfterFail"},
	})

	// Inject a write failure on transcript_events via a temporary SQLite trigger.
	rawDB, err := sql.Open("sqlite", "file:"+dbPath)
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	if _, err := rawDB.Exec(`CREATE TRIGGER abort_events_insert BEFORE INSERT ON transcript_events BEGIN SELECT RAISE(ABORT, 'injected_write_fail'); END;`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}

	// Both EnsureSessionIndexed calls MUST propagate failure and NOT advance cursor_token.
	if err := EnsureSessionIndexed(ctx, st, codexURI); err == nil {
		t.Fatalf("expected Codex EnsureSessionIndexed to fail under write abort")
	}
	if err := EnsureSessionIndexed(ctx, st, agyURI); err == nil {
		t.Fatalf("expected Antigravity EnsureSessionIndexed to fail under write abort")
	}

	codexSrcFailed, _ := st.GetTranscriptSource(ctx, "codex:jsonl:"+codexPath)
	agySrcFailed, _ := st.GetTranscriptSource(ctx, "antigravity:jsonl:"+agyPath)
	if codexSrcFailed.CursorToken != codexSrcBefore.CursorToken {
		t.Fatalf("codex cursor advanced despite write failure: before=%s after=%s", codexSrcBefore.CursorToken, codexSrcFailed.CursorToken)
	}
	if agySrcFailed.CursorToken != agySrcBefore.CursorToken {
		t.Fatalf("antigravity cursor advanced despite write failure: before=%s after=%s", agySrcBefore.CursorToken, agySrcFailed.CursorToken)
	}

	// Remove the trigger and retry -> both appended events must be indexed cleanly with zero loss/duplicates.
	if _, err := rawDB.Exec(`DROP TRIGGER abort_events_insert;`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}
	_ = rawDB.Close()

	if err := EnsureSessionIndexed(ctx, st, codexURI); err != nil {
		t.Fatalf("codex retry EnsureSessionIndexed failed: %v", err)
	}
	if err := EnsureSessionIndexed(ctx, st, agyURI); err != nil {
		t.Fatalf("antigravity retry EnsureSessionIndexed failed: %v", err)
	}

	codexEvs, err := st.ListTranscriptEvents(ctx, codexURI)
	if err != nil || len(codexEvs) != 2 || codexEvs[1].TextSnippet != "CodexAppendedAfterFail" {
		t.Fatalf("codex events after retry mismatch: err=%v evs=%+v", err, codexEvs)
	}
	agyEvs, err := st.ListTranscriptEvents(ctx, agyURI)
	if err != nil || len(agyEvs) != 2 || agyEvs[1].TextSnippet != "AgyAppendedAfterFail" {
		t.Fatalf("antigravity events after retry mismatch: err=%v evs=%+v", err, agyEvs)
	}
}

func TestCodexAndAntigravityConcurrentCommitTranscriptDeltaNoDuplicates(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "lap", "state.db")
	t.Setenv("HOME", tmp)
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("CODEX_HOME", filepath.Join(tmp, ".codex"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, ".gemini"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")

	agyID := "agy-conc-001"
	agyPath := filepath.Join(tmp, ".gemini", "antigravity-cli", "brain", agyID, ".system_generated", "logs", "transcript.jsonl")
	agyURI := "lap://antigravity/" + agyID
	writeTestJSONL(t, agyPath, []map[string]any{
		{"type": "USER_INPUT", "created_at": "2026-12-22T10:00:01Z", "content": "ConcLine1"},
		{"type": "PLANNER_RESPONSE", "created_at": "2026-12-22T10:00:02Z", "content": "ConcLine2"},
		{"type": "GENERIC", "status": "OK", "created_at": "2026-12-22T10:00:03Z", "content": "ConcLine3"},
	})

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: agyURI, Driver: "antigravity", Ownership: "observed", Status: "stopped", UpdatedAt: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("upsert session: %v", err)
	}

	const workers = 4
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			_ = EnsureSessionIndexed(ctx, st, agyURI)
		}()
	}
	wg.Wait()

	evs, err := st.ListTranscriptEvents(ctx, agyURI)
	if err != nil || len(evs) != 3 {
		t.Fatalf("expected exactly 3 deduplicated events under concurrent sync, err=%v len=%d", err, len(evs))
	}
	for i, ev := range evs {
		if ev.Seq != i+1 {
			t.Fatalf("expected contiguous seq %d, got %d", i+1, ev.Seq)
		}
	}
}
