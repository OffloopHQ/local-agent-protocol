package cli

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pressly/goose/v3"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/spec"
)

func runCompactTestCLI(args ...string) (stdout, stderr string, err error) {
	root := NewRootCommand()
	var outBuf, errBuf bytes.Buffer
	root.SetOut(&outBuf)
	root.SetErr(&errBuf)
	root.SetArgs(args)
	err = root.Execute()
	return outBuf.String(), errBuf.String(), err
}

func isolateCLITestEnv(t *testing.T) (tmp, lapHome, codexHome string) {
	t.Helper()
	tmp = t.TempDir()
	lapHome = filepath.Join(tmp, "lap")
	codexHome = filepath.Join(tmp, "codex")
	for k, v := range map[string]string{
		"LAP_HOME":                    lapHome,
		"CODEX_HOME":                  codexHome,
		"LAP_CLAUDE_HOME":             filepath.Join(tmp, "claude"),
		"CLAUDE_CONFIG_DIR":           "",
		"LAP_CLAUDE_APPSUPPORT":       filepath.Join(tmp, "claude-app"),
		"LAP_GEMINI_HOME":             filepath.Join(tmp, "gemini"),
		"LAP_ANTIGRAVITY_HOME":        filepath.Join(tmp, "gemini"),
		"LAP_OPENCODE_DATA_DIR":       filepath.Join(tmp, "opencode"),
		"LAP_GROKBOT_HOME":            filepath.Join(tmp, "grok"),
		"LAP_GROKBOT_APP_SUPPORT":     filepath.Join(tmp, "grok-as"),
		"LAP_DISABLE_LIVE_CLI_PROBE":  "1",
		"LAP_TRANSCRIPT_RETENTION_DAYS": "",
	} {
		t.Setenv(k, v)
	}
	return tmp, lapHome, codexHome
}

func createLegacyTranscriptTestDB(t *testing.T, lapHome string) string {
	t.Helper()
	dbPath := filepath.Join(lapHome, "state.db")
	rawDB, err := sql.Open("sqlite", dbPath)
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
	if _, err := provider.UpTo(context.Background(), 8); err != nil {
		t.Fatalf("migrate to v8: %v", err)
	}
	if _, err := rawDB.Exec(`
		INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
		VALUES ('lap://codex/v8-s1', '', 1, 'user', 'message', '', '', 'legacy v8 content', '/tmp/v8.jsonl', 0, 20, 1000)
	`); err != nil {
		t.Fatal(err)
	}
	return dbPath
}

func queryROInt64(t *testing.T, dbPath, query string) int64 {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+store.EscapeSQLiteURIPath(dbPath)+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int64
	if err := db.QueryRow(query).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func readSchemaVersion(t *testing.T, dbPath string) int64 {
	t.Helper()
	return queryROInt64(t, dbPath, `SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`)
}

func TestCompactCLI_DryRunAndVerifyDoNotMigrateLegacyAndRejectConflictingFlags(t *testing.T) {
	lapHome := t.TempDir()
	dbPath := createLegacyTranscriptTestDB(t, lapHome)
	t.Setenv("LAP_HOME", lapHome)

	beforeBytes, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Mutually exclusive / invalid flag combinations must fail BEFORE touching v8 DB.
	for _, bad := range [][]string{
		{"compact", "--dry-run", "--decompress-all"},
		{"compact", "--dry-run", "--downgrade-legacy-schema"},
		{"compact", "--dry-run", "--rebuild-fts"},
		{"compact", "--verify-fts", "--rebuild-fts"},
		{"compact", "--downgrade-legacy-schema", "--decompress-all"},
		{"compact", "--downgrade-legacy-schema", "--budget", "100ms"},
		{"compact", "--verify-fts", "--verify-sample", "-1"},
		{"compact", "--budget", "100ms", "--full-vacuum"},
		{"compact", "--budget", "100ms", "--enable-incremental-vacuum"},
	} {
		if _, _, err := runCompactTestCLI(bad...); err == nil {
			t.Fatalf("expected error for %v", bad)
		}
		if ver := readSchemaVersion(t, dbPath); ver != 8 {
			t.Fatalf("flags %v unexpectedly migrated v8 DB to v%d", bad, ver)
		}
	}

	// 2. Read-only / non-migrating commands on legacy DB error cleanly and leave schema & bytes untouched.
	for _, roCmd := range [][]string{
		{"compact", "--dry-run"},
		{"compact", "--verify-fts", "--json"},
		{"compact", "--decompress-all"},
		{"compact", "--downgrade-legacy-schema"},
	} {
		if _, _, err := runCompactTestCLI(roCmd...); err == nil {
			t.Fatalf("expected %v on v8 DB to return error", roCmd)
		}
		if ver := readSchemaVersion(t, dbPath); ver != 8 {
			t.Fatalf("%v unexpectedly migrated v8 DB to v%d", roCmd, ver)
		}
	}
	afterBytes, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(beforeBytes, afterBytes) {
		t.Fatalf("read-only compact commands modified v8 state.db bytes")
	}
}

func TestCompactCLI_VerifyFTSFailureReturnsNonZeroInBothTextAndJSON(t *testing.T) {
	lapHome := t.TempDir()
	t.Setenv("LAP_HOME", lapHome)
	dbPath := filepath.Join(lapHome, "state.db")

	ctx := context.Background()
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	ev := &store.TranscriptEvent{
		SessionURI: "lap://codex/cli-verify", Seq: 1, Role: "user", Kind: "message",
		TextSnippet: "original expected token phrase", RawFile: "/tmp/c.jsonl", RawOffset: 0, RawLen: 40,
	}
	if err := st.InsertTranscriptEvent(ctx, ev); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// Healthy DB: BOTH text and JSON modes succeed with ok=true and structuralChecked=true.
	for _, args := range [][]string{{"compact", "--verify-fts"}, {"compact", "--verify-fts", "--json"}} {
		out, _, err := runCompactTestCLI(args...)
		if err != nil {
			t.Fatalf("expected healthy DB %v to succeed, got err=%v out=%s", args, err, out)
		}
		if len(args) == 3 {
			var parsed store.FTSVerifyReport
			if err := json.Unmarshal([]byte(out), &parsed); err != nil {
				t.Fatalf("healthy JSON parse failed: %v (%q)", err, out)
			}
			if !parsed.OK || !parsed.StructuralChecked || !parsed.StructuralOK {
				t.Fatalf("expected healthy report ok=true structuralChecked=true structuralOk=true, got %+v", parsed)
			}
		} else if !strings.Contains(out, "ok=true") {
			t.Fatalf("expected healthy text output with ok=true, got %s", out)
		}
	}

	// Inject a wrong-term FTS corruption directly.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = rawDB.Exec(`DELETE FROM transcript_fts WHERE rowid = ?`, ev.ID)
	_, _ = rawDB.Exec(`INSERT INTO transcript_fts(rowid, text_snippet, tool_name, files_touched) VALUES (?, 'corrupted mismatch token phrase', '', '')`, ev.ID)
	_ = rawDB.Close()

	// Text mode: returns non-zero error AND prints report.
	textOut, _, err := runCompactTestCLI("compact", "--verify-fts")
	if err == nil {
		t.Fatalf("expected non-zero error on corrupted FTS in text mode")
	}
	if !strings.Contains(textOut, "ok=false") {
		t.Fatalf("expected text report with ok=false, got: %s", textOut)
	}

	// JSON mode: MUST ALSO return non-zero error AND output valid JSON report with ok=false.
	jsonOut, _, err := runCompactTestCLI("compact", "--verify-fts", "--json")
	if err == nil {
		t.Fatalf("expected non-zero error on corrupted FTS in JSON mode")
	}
	var parsed store.FTSVerifyReport
	if err := json.Unmarshal([]byte(jsonOut), &parsed); err != nil {
		t.Fatalf("expected valid JSON report on stdout, got %q err=%v", jsonOut, err)
	}
	if parsed.OK || parsed.MismatchedRows != 1 {
		t.Fatalf("expected ok=false mismatchedRows=1 in JSON report, got %+v", parsed)
	}
}

func TestCompactCLI_VerifySampleDefaultAndDowngradeLegacySchemaRoundtrip(t *testing.T) {
	lapHome := t.TempDir()
	t.Setenv("LAP_HOME", lapHome)
	dbPath := filepath.Join(lapHome, "state.db")

	ctx := context.Background()
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	body := strings.Repeat("cli downgrade compressible payload segment ", 24)
	for i := 1; i <= 12; i++ {
		if err := st.InsertTranscriptEvent(ctx, &store.TranscriptEvent{
			SessionURI:  "lap://codex/cli-down",
			Seq:         i,
			Role:        "tool",
			Kind:        "tool_result",
			TextSnippet: body + "unique_cli_down_tok",
			RawFile:     "/tmp/cli-down.jsonl",
			RawOffset:   int64(i * 1000),
			RawLen:      1000,
			CreatedAt:   int64(5000 + i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.CompactTranscriptSnippets(ctx, store.CompactOpts{HotWindowEvents: 4, Level: store.CompressionLevelFast}); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// Default --verify-fts uses sampled(1000); explicit --verify-sample 0 switches to full mode.
	defOut, _, err := runCompactTestCLI("compact", "--verify-fts")
	if err != nil || !strings.Contains(defOut, "mode=sampled(1000)") {
		t.Fatalf("expected default --verify-fts to report mode=sampled(1000), got out=%q err=%v", defOut, err)
	}
	fullOut, _, err := runCompactTestCLI("compact", "--verify-fts", "--verify-sample", "0")
	if err != nil || !strings.Contains(fullOut, "mode=full") {
		t.Fatalf("expected --verify-sample 0 to report mode=full, got out=%q err=%v", fullOut, err)
	}

	// --downgrade-legacy-schema decompresses all 8 cold rows and downgrades state.db to schema v8.
	downOut, _, err := runCompactTestCLI("compact", "--downgrade-legacy-schema", "--json")
	if err != nil {
		t.Fatalf("expected --downgrade-legacy-schema to succeed, got out=%q err=%v", downOut, err)
	}
	var rep store.LegacyDowngradeReport
	if err := json.Unmarshal([]byte(downOut), &rep); err != nil {
		t.Fatalf("parse downgrade JSON: %v (%q)", err, downOut)
	}
	if rep.DecompressedRows != 8 || rep.SchemaVersion != store.LegacyWritableReaderSchemaVersion {
		t.Fatalf("unexpected CLI downgrade report: %+v", rep)
	}
	if ver := readSchemaVersion(t, dbPath); ver != store.LegacyWritableReaderSchemaVersion {
		t.Fatalf("expected schema v%d after CLI downgrade, got v%d", store.LegacyWritableReaderSchemaVersion, ver)
	}
}

func TestWarmSearchCLI_AutoCompactsAcrossHotWindowAndRespectsNoSync(t *testing.T) {
	tmp, lapHome, codexHome := isolateCLITestEnv(t)

	dbPath := filepath.Join(lapHome, "state.db")
	ctx := context.Background()
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	payload := strings.Repeat("warm cli search compressible payload segment ", 18)
	seed := make([]*store.TranscriptEvent, 0, 4990)
	for i := 1; i <= 4990; i++ {
		seed = append(seed, &store.TranscriptEvent{
			SessionURI:  "lap://codex/warm-cli-seed",
			Seq:         i,
			Role:        "tool",
			Kind:        "tool_result",
			TextSnippet: payload,
			RawFile:     filepath.Join(tmp, "seed.jsonl"),
			RawOffset:   int64(i * 900),
			RawLen:      900,
			CreatedAt:   int64(1000 + i),
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, seed); err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	_ = st.Close()

	countCompressed := func() int64 {
		t.Helper()
		return queryROInt64(t, dbPath, `SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 1`)
	}

	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "28")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeCodexRollout := func(id, tok string, n int) {
		t.Helper()
		lines := make([]string, 0, n+1)
		lines = append(lines, `{"timestamp":"2026-12-28T10:00:00Z","type":"session_meta","payload":{"id":"`+id+`","cwd":"`+tmp+`"}}`)
		for i := 0; i < n; i++ {
			lines = append(lines, `{"timestamp":"2026-12-28T10:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"`+tok+" "+payload+`"}]}}`)
		}
		if err := os.WriteFile(filepath.Join(codexDir, "rollout-2026-12-28T10-00-00-"+id+".jsonl"), []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	writeCodexRollout("warm-cross-1", "warm_cross_tok_1", 30)

	// 1. --no-sync must NOT trigger auto-compaction.
	if _, _, err := runCompactTestCLI("search", "warm_cross_tok_1", "--no-sync", "--json"); err != nil {
		t.Fatalf("search --no-sync failed: %v", err)
	}
	if n := countCompressed(); n != 0 {
		t.Fatalf("--no-sync must not compress rows, got %d", n)
	}

	// 2. LAP_DISABLE_AUTO_COMPACT=1 syncs the 30 events (total 5,020) without compressing.
	t.Setenv("LAP_DISABLE_AUTO_COMPACT", "1")
	if _, _, err := runCompactTestCLI("search", "warm_cross_tok_1", "--json"); err != nil {
		t.Fatalf("warm search with disable switch failed: %v", err)
	}
	if n := countCompressed(); n != 0 {
		t.Fatalf("LAP_DISABLE_AUTO_COMPACT=1 must keep 0 compressed rows, got %d", n)
	}

	// 3. Re-enable auto-compact: warm CLI `agents search` automatically compacts all 20 cold rows.
	t.Setenv("LAP_DISABLE_AUTO_COMPACT", "")
	if _, _, err := runCompactTestCLI("search", "warm_cross_tok_1", "--json"); err != nil {
		t.Fatalf("warm search #1 failed: %v", err)
	}
	if n := countCompressed(); n != 20 {
		t.Fatalf("expected warm search crossing 5000 rows to compact 20 cold rows, got %d", n)
	}

	// 4. Add a burst of 220 more events (5,240 total): continuous warm CLI `agents search` keeps compacting.
	writeCodexRollout("warm-cross-2", "warm_cross_tok_2", 220)
	if _, _, err := runCompactTestCLI("search", "warm_cross_tok_2", "--json"); err != nil {
		t.Fatalf("warm search #2 failed: %v", err)
	}
	if n := countCompressed(); n <= 20 {
		t.Fatalf("expected continuous warm search after growth to compress additional cold rows (>20), got %d", n)
	}
}
