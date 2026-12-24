package indexer

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestZeroWaitColdStartFallbacks(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	// Isolate all harness homes into tmp.
	codexHome := filepath.Join(tmp, "codex")
	claudeHome := filepath.Join(tmp, "claude")
	agyHome := filepath.Join(tmp, "gemini")
	opencodeDir := filepath.Join(tmp, "opencode")
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-app"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyHome)
	t.Setenv("LAP_OPENCODE_DATA_DIR", opencodeDir)
	t.Setenv("LAP_DSH_HOME", filepath.Join(tmp, "dsh"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")

	// 1. Seed a Codex SQLite DB + rollout JSONL.
	if err := os.MkdirAll(filepath.Join(codexHome, "sessions", "2026", "12", "06"), 0o755); err != nil {
		t.Fatal(err)
	}
	rolloutPath := filepath.Join(codexHome, "sessions", "2026", "12", "06", "rollout-2026-12-06T08-00-00-aaaa1111-2222-3333-4444-555566667777.jsonl")
	if err := os.WriteFile(rolloutPath, []byte(`{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Fix oauth refresh token race condition"}]}}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	codexDBPath := filepath.Join(codexHome, "state_1.sqlite")
	cdb, err := sql.Open("sqlite", codexDBPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = cdb.Exec(`CREATE TABLE threads (id TEXT PRIMARY KEY, rollout_path TEXT, cwd TEXT, title TEXT, updated_at_ms INTEGER);
		INSERT INTO threads VALUES ('aaaa1111-2222-3333-4444-555566667777', ?, '/work/auth', 'OAuth race fix', ?);`,
		rolloutPath, time.Now().UnixMilli())
	_ = cdb.Close()
	if err != nil {
		t.Fatal(err)
	}

	// 2. Seed a Claude Code project JSONL.
	claudeProj := filepath.Join(claudeHome, "projects", "-work-web")
	if err := os.MkdirAll(claudeProj, 0o755); err != nil {
		t.Fatal(err)
	}
	claudeJSONL := filepath.Join(claudeProj, "bbbb9999-1111-2222-3333-444455556666.jsonl")
	if err := os.WriteFile(claudeJSONL, []byte(`{"type":"user","sessionId":"bbbb9999-1111-2222-3333-444455556666","cwd":"/work/web","message":{"role":"user","content":"Investigating oauth token expiry"}}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 3. Test FastDiscoverRecentSessions with ZERO state.db!
	sessions, total, byDriver, err := FastDiscoverRecentSessions(ctx, store.SessionFilter{
		IncludeAll: true,
		Limit:      25,
	})
	if err != nil {
		t.Fatalf("FastDiscoverRecentSessions failed: %v", err)
	}
	if total < 2 || len(sessions) < 2 {
		t.Fatalf("expected >=2 cold discovered sessions, got total=%d len=%d", total, len(sessions))
	}
	if byDriver["codex"] != 1 || byDriver["claude-code"] != 1 {
		t.Fatalf("expected codex=1 and claude-code=1, got %+v", byDriver)
	}

	// 4. Test FallbackSearchTranscripts with ZERO FTS5 index!
	hits, mode, err := FallbackSearchTranscripts(ctx, store.SearchOpts{
		Query: "oauth",
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("FallbackSearchTranscripts failed: %v", err)
	}
	if len(hits) < 2 {
		t.Fatalf("expected >=2 fallback search hits (mode=%s), got %d", mode, len(hits))
	}

	// 5. Test ResolveSingleSessionDirect on an empty state.db using suffix selector!
	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if st.HasSessions(ctx) {
		t.Fatalf("expected brand-new empty state.db")
	}
	sess, err := ResolveSingleSessionDirect(ctx, st, "555566667777")
	if err != nil || sess == nil {
		t.Fatalf("ResolveSingleSessionDirect(suffix) failed: err=%v sess=%v", err, sess)
	}
	if !strings.HasSuffix(sess.SessionURI, "aaaa1111-2222-3333-4444-555566667777") {
		t.Fatalf("unexpected resolved URI: %s", sess.SessionURI)
	}

	// 6. Test BackgroundSyncManager finishes full sync cleanly without aborting.
	bg := NewBackgroundSyncManager(15 * time.Second)
	_ = bg.TriggerOrJoin(ctx, st, SyncOptions{}, 1*time.Millisecond)
	deadline := time.Now().Add(5 * time.Second)
	for bg.IsSyncing() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if bg.IsSyncing() {
		t.Fatalf("background sync did not complete within 5s")
	}
	if !st.HasSessions(ctx) {
		t.Fatalf("expected background sync to populate state.db")
	}
}

func TestFallbackSearchCodexNonUUIDFilenameReadsHeaderID(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	codexHome := filepath.Join(tmp, "codex")
	sessDir := filepath.Join(codexHome, "sessions", "2026", "12", "05")
	if err := os.MkdirAll(sessDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-app"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))

	rollout := filepath.Join(sessDir, "rollout-demo.jsonl")
	content := `{"type":"session_meta","payload":{"id":"thr_demo_codex","cwd":"/tmp/demo"}}` + "\n" +
		`{"type":"response_item","payload":{"type":"message","role":"assistant","content":"Fixed mutex race condition"}}` + "\n"
	if err := os.WriteFile(rollout, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}

	hits, _, err := FallbackSearchTranscripts(ctx, store.SearchOpts{Query: "mutex", Driver: "codex", Limit: 5})
	if err != nil {
		t.Fatalf("FallbackSearchTranscripts: %v", err)
	}
	if len(hits) == 0 || hits[0].SessionURI != "lap://codex/thr_demo_codex" {
		t.Fatalf("expected lap://codex/thr_demo_codex, got %+v", hits)
	}
}
