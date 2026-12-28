package indexer

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestSyncAll_DriversScopedAndClaudeCoworkIsolation(t *testing.T) {
	tmp := t.TempDir()
	codexHome := filepath.Join(tmp, "codex")
	claudeHome := filepath.Join(tmp, "claude")
	claudeApp := filepath.Join(tmp, "claude-app")
	agyBase := filepath.Join(tmp, "gemini")
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("LAP_CLAUDE_APPSUPPORT", claudeApp)
	t.Setenv("LAP_GEMINI_HOME", agyBase)
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyBase)
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_GROKBOT_HOME", filepath.Join(tmp, "grok"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", filepath.Join(tmp, "grok-as"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("LAP_TRANSCRIPT_RETENTION_DAYS", "")

	nowISO := time.Now().UTC().Format(time.RFC3339)

	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "22")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	codexContent := strings.Join([]string{
		fmt.Sprintf(`{"timestamp":%q,"type":"session_meta","payload":{"id":"scoped-codex-1","cwd":"/tmp/codex"}}`, nowISO),
		fmt.Sprintf(`{"timestamp":%q,"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"codex scoped needle"}]}}`, nowISO),
	}, "\n") + "\n"
	if err := os.WriteFile(filepath.Join(codexDir, "rollout-2026-12-22-scoped-codex-1.jsonl"), []byte(codexContent), 0o644); err != nil {
		t.Fatal(err)
	}

	claudeDir := filepath.Join(claudeHome, "projects", "-tmp-claude")
	if err := os.MkdirAll(claudeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	claudeContent := fmt.Sprintf(`{"type":"user","sessionId":"scoped-claude-1","cwd":"/tmp/claude","uuid":"u1","timestamp":%q,"message":{"role":"user","content":"claude code scoped needle"}}`+"\n", nowISO)
	if err := os.WriteFile(filepath.Join(claudeDir, "scoped-claude-1.jsonl"), []byte(claudeContent), 0o644); err != nil {
		t.Fatal(err)
	}

	coworkDir := filepath.Join(claudeApp, "local-agent-mode-sessions", "org1", "local_scoped-cowork-1")
	if err := os.MkdirAll(coworkDir, 0o755); err != nil {
		t.Fatal(err)
	}
	coworkContent := fmt.Sprintf(`{"type":"user","sessionId":"scoped-cowork-1","cwd":"/tmp/cowork","uuid":"cw1","timestamp":%q,"message":{"role":"user","content":"claude cowork scoped needle"}}`+"\n", nowISO)
	if err := os.WriteFile(filepath.Join(coworkDir, "audit.jsonl"), []byte(coworkContent), 0o644); err != nil {
		t.Fatal(err)
	}

	agyDir := filepath.Join(agyBase, "antigravity-cli", "brain", "scoped-agy-1", ".system_generated", "logs")
	if err := os.MkdirAll(agyDir, 0o755); err != nil {
		t.Fatal(err)
	}
	agyContent := fmt.Sprintf(`{"type":"USER_INPUT","step_index":1,"created_at":%q,"content":"antigravity scoped needle"}`+"\n", nowISO)
	if err := os.WriteFile(filepath.Join(agyDir, "transcript.jsonl"), []byte(agyContent), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if got := NormalizeDriverName("gemini"); got != "gemini-cli" {
		t.Fatalf("expected NormalizeDriverName(gemini)=gemini-cli, got %q", got)
	}

	stCode, err := store.Open(ctx, filepath.Join(tmp, "claude-code-only.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer stCode.Close()
	if _, err := SyncAll(ctx, stCode, SyncOptions{Drivers: []string{"claude_code"}}); err != nil {
		t.Fatalf("SyncAll(claude_code) error: %v", err)
	}
	if _, err := stCode.GetSessionExact(ctx, "lap://claude-code/scoped-claude-1"); err != nil {
		t.Fatalf("expected claude-code session: %v", err)
	}
	if _, err := stCode.GetSessionExact(ctx, "lap://claude-cowork/scoped-cowork-1"); err == nil {
		t.Fatalf("claude-cowork must NOT be indexed when Drivers=[claude_code]")
	}

	stCowork, err := store.Open(ctx, filepath.Join(tmp, "claude-cowork-only.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer stCowork.Close()
	if _, err := SyncAll(ctx, stCowork, SyncOptions{Drivers: []string{"claude-cowork"}}); err != nil {
		t.Fatalf("SyncAll(claude-cowork) error: %v", err)
	}
	if _, err := stCowork.GetSessionExact(ctx, "lap://claude-cowork/scoped-cowork-1"); err != nil {
		t.Fatalf("expected claude-cowork session: %v", err)
	}
	if _, err := stCowork.GetSessionExact(ctx, "lap://claude-code/scoped-claude-1"); err == nil {
		t.Fatalf("claude-code must NOT be indexed when Drivers=[claude-cowork]")
	}

	if err := os.RemoveAll(claudeHome); err != nil {
		t.Fatal(err)
	}
	if !HasReadableFallbackRoots([]string{"claude-cowork"}) {
		t.Fatalf("expected HasReadableFallbackRoots([claude-cowork])=true")
	}
	if HasReadableFallbackRoots([]string{"claude-code"}) {
		t.Fatalf("expected HasReadableFallbackRoots([claude-code])=false")
	}
}

func TestExactDiskIdentity_LongCodexHeaderNonUUIDSubagentAndCoworkDualID(t *testing.T) {
	tmp := t.TempDir()
	codexHome := filepath.Join(tmp, "codex")
	claudeHome := filepath.Join(tmp, "claude")
	claudeApp := filepath.Join(tmp, "claude-app")
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("LAP_CLAUDE_APPSUPPORT", claudeApp)
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "agy"))

	ctx := context.Background()
	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "22")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// 1. Codex long >4096B session_meta header: trailing UUID segment MUST NOT bypass exact ID check!
	fullUUID := "11111111-2222-3333-4444-555555555555"
	longHeader := fmt.Sprintf(`{"timestamp":"2026-12-22T10:00:00Z","type":"session_meta","payload":{"base_instructions":%q,"id":%q,"cwd":"/repo/long"}}`,
		strings.Repeat("I", 5200), fullUUID)
	longMsg := `{"timestamp":"2026-12-22T10:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"longHeaderCodexNeedle"}]}}`
	longFile := filepath.Join(codexDir, "rollout-2026-12-22T10-00-00-"+fullUUID+".jsonl")
	if err := os.WriteFile(longFile, []byte(longHeader+"\n"+longMsg+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if got, err := ResolveExactSessionDiskPath(ctx, "codex", "555555555555"); err != nil || got != "" {
		t.Fatalf("trailing UUID segment must NOT match long-header Codex rollout, got=%q err=%v", got, err)
	}
	if got, err := ResolveExactSessionDiskPath(ctx, "codex", fullUUID); err != nil || got != longFile {
		t.Fatalf("full UUID must match long-header Codex rollout, got=%q err=%v", got, err)
	}

	// 2. Codex non-UUID filename whose session_meta.payload.id != filename: Search -> Read roundtrip!
	nonUUIDFile := filepath.Join(codexDir, "rollout-demo.jsonl")
	nonUUIDContent := `{"type":"session_meta","payload":{"id":"thr_demo_exact","cwd":"/repo/demo"}}` + "\n" +
		`{"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"nonUuidCodexNeedle"}]}}` + "\n"
	if err := os.WriteFile(nonUUIDFile, []byte(nonUUIDContent), 0o644); err != nil {
		t.Fatal(err)
	}
	hits, _, err := FallbackSearchTranscripts(ctx, store.SearchOpts{Query: "nonUuidCodexNeedle", Drivers: []string{"codex"}, Limit: 5})
	if err != nil || len(hits) != 1 || hits[0].SessionURI != "lap://codex/thr_demo_exact" {
		t.Fatalf("expected non-UUID codex hit lap://codex/thr_demo_exact, got %+v err=%v", hits, err)
	}
	page, _, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", hits[0].SessionURI, "thr_demo_exact", hits[0].Seq, 1)
	if err != nil || len(page) != 1 || !strings.Contains(page[0].TextSnippet, "nonUuidCodexNeedle") {
		t.Fatalf("non-UUID codex Search->Read failed: page=%+v err=%v", page, err)
	}

	// 3. Claude Code subagent whose JSONL lines carry parent UUID as sessionId: Search -> Read roundtrip!
	parentID := "parent-uuid-1111"
	subID := "agent-sub99"
	subDir := filepath.Join(claudeHome, "projects", "-tmp-p", parentID, "subagents")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	subFile := filepath.Join(subDir, subID+".jsonl")
	subContent := fmt.Sprintf(`{"type":"user","sessionId":%q,"isSidechain":true,"uuid":"s1","message":{"role":"user","content":"claudeSubagentParityNeedle"}}`+"\n", parentID)
	if err := os.WriteFile(subFile, []byte(subContent), 0o644); err != nil {
		t.Fatal(err)
	}
	subHits, _, err := FallbackSearchTranscripts(ctx, store.SearchOpts{Query: "claudeSubagentParityNeedle", Drivers: []string{"claude-code"}, Limit: 5})
	if err != nil || len(subHits) != 1 || subHits[0].SessionURI != "lap://claude-code/"+subID {
		t.Fatalf("expected subagent hit lap://claude-code/%s, got %+v err=%v", subID, subHits, err)
	}
	subPage, _, err := LoadTranscriptEventsPageFromDisk(ctx, "claude-code", subHits[0].SessionURI, subID, subHits[0].Seq, 1)
	if err != nil || len(subPage) != 1 || !strings.Contains(subPage[0].TextSnippet, "claudeSubagentParityNeedle") {
		t.Fatalf("subagent Search->Read failed: page=%+v err=%v", subPage, err)
	}

	// 4. Claude Cowork dual-ID layout (local_<desk>.json with cliSessionId + local_<desk>/audit.jsonl without sessionId).
	cwOrg := filepath.Join(claudeApp, "local-agent-mode-sessions", "acct", "org")
	cwLocal := "local_aaaa0000-1111-2222-3333-444455556666"
	cwCLI := "bbbb9999-8888-7777-6666-555544443333"
	if err := os.MkdirAll(filepath.Join(cwOrg, cwLocal), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cwOrg, cwLocal+".json"), []byte(fmt.Sprintf(`{"sessionId":%q,"cliSessionId":%q,"cwd":"/tmp/cw"}`, cwLocal, cwCLI)), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cwOrg, cwLocal, "audit.jsonl"), []byte(`{"type":"user","message":{"role":"user","content":"coworkDualIdParityNeedle"}}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cwHits, _, err := FallbackSearchTranscripts(ctx, store.SearchOpts{Query: "coworkDualIdParityNeedle", Drivers: []string{"claude-cowork"}, Limit: 5})
	if err != nil || len(cwHits) != 1 || cwHits[0].SessionURI != "lap://claude-cowork/"+cwCLI {
		t.Fatalf("expected cowork hit lap://claude-cowork/%s, got %+v err=%v", cwCLI, cwHits, err)
	}
	cwPage, _, err := LoadTranscriptEventsPageFromDisk(ctx, "claude-cowork", cwHits[0].SessionURI, cwCLI, cwHits[0].Seq, 1)
	if err != nil || len(cwPage) != 1 || !strings.Contains(cwPage[0].TextSnippet, "coworkDualIdParityNeedle") {
		t.Fatalf("cowork dual-ID Search->Read failed: page=%+v err=%v", cwPage, err)
	}
	if badAudit, err := ResolveExactSessionDiskPath(ctx, "claude-cowork", "audit"); err != nil || badAudit != "" {
		t.Fatalf("lap://claude-cowork/audit must NOT match audit.jsonl, got %q err=%v", badAudit, err)
	}

	// 5. P1-1: Codex 300 KiB session_meta (id="A") + leading space + response_item (id="B")
	// MUST resolve to "A" and NEVER treat response_item.payload.id ("B") as session ID.
	leadSpaceFile := filepath.Join(codexDir, "rollout-lead-space-300k.jsonl")
	leadSpaceContent := fmt.Sprintf("  {\"type\":\"session_meta\",\"payload\":{\"id\":\"codex-real-A\",\"base_instructions\":%q}}\n", strings.Repeat("Z", 300*1024)) +
		`{"type":"response_item","payload":{"id":"msg-imposter-B","type":"message","role":"user","content":[{"type":"input_text","text":"sessionMetaOnlyNeedle"}]}}` + "\n"
	if err := os.WriteFile(leadSpaceFile, []byte(leadSpaceContent), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := ResolveExactSessionDiskPath(ctx, "codex", "codex-real-A"); err != nil || got != leadSpaceFile {
		t.Fatalf("expected 300KiB leading-space session_meta to resolve to codex-real-A, got=%q err=%v", got, err)
	}
	if got, err := ResolveExactSessionDiskPath(ctx, "codex", "msg-imposter-B"); err != nil || got != "" {
		t.Fatalf("response_item payload.id must NEVER match as Codex session ID, got=%q err=%v", got, err)
	}

	// 6. Negative exact identity tests (short prefix/suffix, wildcards, wrong provider).
	for _, tc := range []struct {
		provider string
		id       string
	}{
		{"codex", "11111111"},
		{"codex", "555555555555"},
		{"claude-code", "agent-sub*"},
		{"claude-code", "agent-sub??"},
		{"claude-code", fullUUID},
		{"codex", subID},
	} {
		if got, err := ResolveExactSessionDiskPath(ctx, tc.provider, tc.id); err != nil || got != "" {
			t.Fatalf("expected empty path for non-exact (%s, %s), got=%q err=%v", tc.provider, tc.id, got, err)
		}
	}
}

func TestWatermarkDeferredOnCommitFailureAndRecoversOnRetry(t *testing.T) {
	tmp := t.TempDir()
	claudeHome := filepath.Join(tmp, "claude")
	agyBase := filepath.Join(tmp, "gemini")
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "codex"))
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-app"))
	t.Setenv("LAP_GEMINI_HOME", agyBase)
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyBase)
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("LAP_TRANSCRIPT_RETENTION_DAYS", "")

	nowISO := time.Now().UTC().Format(time.RFC3339)
	claudeDir := filepath.Join(claudeHome, "projects", "-tmp-wm")
	if err := os.MkdirAll(claudeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(claudeDir, "wm-claude-1.jsonl"),
		[]byte(fmt.Sprintf(`{"type":"user","sessionId":"wm-claude-1","cwd":"/tmp/wm","uuid":"u1","timestamp":%q,"message":{"role":"user","content":"claude commit failure recovery needle"}}`+"\n", nowISO)), 0o644); err != nil {
		t.Fatal(err)
	}

	agyDir := filepath.Join(agyBase, "antigravity-cli", "brain", "wm-agy-1", ".system_generated", "logs")
	if err := os.MkdirAll(agyDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agyDir, "transcript.jsonl"),
		[]byte(fmt.Sprintf(`{"type":"USER_INPUT","step_index":1,"created_at":%q,"content":"antigravity commit failure recovery needle"}`+"\n", nowISO)), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	dbPath := filepath.Join(tmp, "wm.db")
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Inject a transient SQLite failure on transcript_events INSERT so body commits fail
	// while ctx remains active (verifies P1-6 failure path, not just pre-cancelled ctx).
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`CREATE TRIGGER fail_te_insert BEFORE INSERT ON transcript_events BEGIN SELECT RAISE(ABORT, 'injected transient commit failure'); END;`); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	rep, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"claude-code", "antigravity"}})
	if err != nil {
		t.Fatalf("unexpected ctx err: %v", err)
	}
	if len(rep.Warnings) == 0 {
		t.Fatalf("expected warnings from injected commit failures")
	}
	if src, err := st.GetTranscriptSource(ctx, "claude-projects:watermark"); err == nil && src != nil {
		t.Fatalf("claude-projects:watermark must NOT advance after body commit failure")
	}
	if src, err := st.GetTranscriptSource(ctx, "antigravity:brain:cli:watermark"); err == nil && src != nil {
		t.Fatalf("antigravity brain watermark must NOT advance after body commit failure")
	}

	// Remove transient fault and re-run normal (non-FullScan) SyncAll: both files MUST recover!
	rawDB, err = sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`DROP TRIGGER fail_te_insert`); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"claude-code", "antigravity"}}); err != nil {
		t.Fatalf("recovery SyncAll error: %v", err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, "lap://claude-code/wm-claude-1"); err != nil || len(evs) != 1 {
		t.Fatalf("expected claude event recovered on retry, got len=%d err=%v", len(evs), err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, "lap://antigravity/wm-agy-1"); err != nil || len(evs) != 1 {
		t.Fatalf("expected antigravity event recovered on retry, got len=%d err=%v", len(evs), err)
	}
}

func TestFallbackSearch_RipgrepAndGoScanParityIgnoresMetadata(t *testing.T) {
	tmp := t.TempDir()
	codexHome := filepath.Join(tmp, "codex")
	agyBase := filepath.Join(tmp, "gemini")
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-app"))
	t.Setenv("LAP_GEMINI_HOME", agyBase)
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyBase)

	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "22")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	codexID := "11111111-2222-3333-4444-555555555555"
	// 6 custom_metadata lines containing the needle BEFORE the single real message event (seq=1).
	lines := []string{
		`{"timestamp":"2026-12-22T10:00:00Z","type":"session_meta","payload":{"id":"` + codexID + `","cwd":"/repo/seq"}}`,
	}
	for i := 0; i < 6; i++ {
		lines = append(lines, `{"type":"custom_metadata","text":"paritySharedNeedle metadata noise"}`)
	}
	lines = append(lines, `{"timestamp":"2026-12-22T10:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"paritySharedNeedle real message"}]}}`)
	if err := os.WriteFile(filepath.Join(codexDir, "rollout-2026-12-22T10-00-00-"+codexID+".jsonl"), []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	agyID := "agy-seq-parity-1"
	agyDir := filepath.Join(agyBase, "antigravity-cli", "brain", agyID, ".system_generated", "logs")
	if err := os.MkdirAll(agyDir, 0o755); err != nil {
		t.Fatal(err)
	}
	plannerRec := map[string]any{
		"type":       "PLANNER_RESPONSE",
		"step_index": 1,
		"created_at": "2026-12-22T10:00:00Z",
		"content":    "first planner message",
		"tool_calls": []any{map[string]any{"name": "edit_file", "args": map[string]any{"path": "/a.go"}}},
	}
	b1, _ := json.Marshal(plannerRec)
	b2 := []byte(`{"type":"USER_INPUT","step_index":2,"created_at":"2026-12-22T10:00:01Z","content":"agyParityNeedle"}`)
	if err := os.WriteFile(filepath.Join(agyDir, "transcript.jsonl"), append(append(b1, '\n'), append(b2, '\n')...), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	verifyBoth := func(label, expectedMode string) {
		t.Helper()
		cHits, mode, err := FallbackSearchTranscripts(ctx, store.SearchOpts{Query: "paritySharedNeedle", Drivers: []string{"codex"}, Limit: 5, MaxHitsPerSession: 1})
		if expectedMode != "" && mode != expectedMode {
			t.Fatalf("[%s] expected fallback mode %q, got %q", label, expectedMode, mode)
		}
		if err != nil || len(cHits) != 1 || cHits[0].Seq != 1 || !strings.Contains(cHits[0].TextSnippet, "real message") {
			t.Fatalf("[%s] expected codex real hit at seq=1 (ignoring 6 custom_metadata lines), got hits=%+v err=%v", label, cHits, err)
		}
		cPage, _, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", "lap://codex/"+codexID, codexID, cHits[0].Seq, 1)
		if err != nil || len(cPage) != 1 || !strings.Contains(cPage[0].TextSnippet, "real message") {
			t.Fatalf("[%s] codex disk page jump failed: page=%+v err=%v", label, cPage, err)
		}

		aHits, _, err := FallbackSearchTranscripts(ctx, store.SearchOpts{Query: "agyParityNeedle", Drivers: []string{"antigravity"}, Limit: 5, MaxHitsPerSession: 1})
		if err != nil || len(aHits) != 1 || aHits[0].Seq != 3 {
			t.Fatalf("[%s] expected antigravity hit at seq=3, got hits=%+v err=%v", label, aHits, err)
		}
		aPage, _, err := LoadTranscriptEventsPageFromDisk(ctx, "antigravity", "lap://antigravity/"+agyID, agyID, aHits[0].Seq, 1)
		if err != nil || len(aPage) != 1 || !strings.Contains(aPage[0].TextSnippet, "agyParityNeedle") {
			t.Fatalf("[%s] antigravity disk page jump failed: page=%+v err=%v", label, aPage, err)
		}
	}

	// Mode 1: Default PATH (assert ripgrep backend explicitly when rg is installed).
	if _, rgErr := exec.LookPath("rg"); rgErr == nil {
		verifyBoth("rg", "live_ripgrep_fallback")
	} else {
		verifyBoth("no-rg-installed", "live_scan_fallback")
	}

	// Mode 2: Force pure-Go fallback by clearing PATH so rg cannot be found.
	t.Setenv("PATH", "")
	verifyBoth("pure-go", "live_scan_fallback")

	// Cancelled context returns context.Canceled cleanly.
	cCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := LoadTranscriptEventsPageFromDisk(cCtx, "codex", "lap://codex/"+codexID, codexID, 1, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

type cancelAfterFirstRead struct {
	reads  int
	cancel context.CancelFunc
}

func (c *cancelAfterFirstRead) Read(p []byte) (int, error) {
	c.reads++
	for i := range p {
		p[i] = 'x'
	}
	if c.reads == 1 {
		c.cancel()
	}
	return len(p), nil
}

func TestOversizedLineConsistencyCodexWatermarkAndInFlightCancel(t *testing.T) {
	tmp := t.TempDir()
	codexHome := filepath.Join(tmp, "codex")
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-app"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("LAP_TRANSCRIPT_RETENTION_DAYS", "")

	// 1. P1-4: In-flight cancellation inside readBoundedLine aborts on next chunk without draining.
	cCtx, cancel := context.WithCancel(context.Background())
	reader := bufio.NewReaderSize(&cancelAfterFirstRead{cancel: cancel}, 4096)
	_, _, _, _, err := readBoundedLine(cCtx, reader, 1024*1024, true)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected in-flight context.Canceled from readBoundedLine, got %v", err)
	}

	// 2. P1-2: >1 MiB line before a short needle stops fallback scan (no distorted seq=1) and fails Read/Sync consistently.
	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "22")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	overID := "oversized-codex-1"
	overFile := filepath.Join(codexDir, "rollout-2026-12-22T10-00-00-"+overID+".jsonl")
	overContent := fmt.Sprintf(`{"type":"session_meta","payload":{"id":%q,"cwd":"/repo/over"}}`, overID) + "\n" +
		fmt.Sprintf(`{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":%q}]}}`, strings.Repeat("O", maxRawHydrateBytes+128)) + "\n" +
		`{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"afterOversizedNeedle"}]}}` + "\n"
	if err := os.WriteFile(overFile, []byte(overContent), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	overHits, _, err := FallbackSearchTranscripts(ctx, store.SearchOpts{Query: "afterOversizedNeedle", Drivers: []string{"codex"}, Limit: 5})
	if err != nil || len(overHits) != 0 {
		t.Fatalf("fallback search must not emit distorted Seq after >1 MiB line, got hits=%+v err=%v", overHits, err)
	}
	if _, _, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", "lap://codex/"+overID, overID, 1, 5); !errors.Is(err, ErrRawSourceUnavailable) {
		t.Fatalf("expected ErrRawSourceUnavailable reading file with >1 MiB line, got %v", err)
	}
	if _, _, _, err := readJSONLLinesIncremental(ctx, overFile, 0); !errors.Is(err, ErrRawSourceUnavailable) {
		t.Fatalf("expected ErrRawSourceUnavailable syncing file with >1 MiB line, got %v", err)
	}
	_ = os.Remove(overFile)

	// 2b. PR #6 tail case: short hit BEFORE a >1 MiB trailing line -> Search finds seq=1 AND Read(from_seq=1) succeeds!
	beforeOverID := "before-oversized-codex-1"
	beforeOverFile := filepath.Join(codexDir, "rollout-2026-12-22T10-00-01-"+beforeOverID+".jsonl")
	beforeOverContent := fmt.Sprintf(`{"type":"session_meta","payload":{"id":%q,"cwd":"/repo/over2"}}`, beforeOverID) + "\n" +
		`{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"beforeOversizedNeedle"}]}}` + "\n" +
		fmt.Sprintf(`{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":%q}]}}`, strings.Repeat("Q", maxRawHydrateBytes+128)) + "\n"
	if err := os.WriteFile(beforeOverFile, []byte(beforeOverContent), 0o644); err != nil {
		t.Fatal(err)
	}
	preHits, _, err := FallbackSearchTranscripts(ctx, store.SearchOpts{Query: "beforeOversizedNeedle", Drivers: []string{"codex"}, Limit: 5})
	if err != nil || len(preHits) != 1 || preHits[0].Seq != 1 {
		t.Fatalf("expected hit at seq=1 before oversized tail, got hits=%+v err=%v", preHits, err)
	}
	prePage, preMore, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", "lap://codex/"+beforeOverID, beforeOverID, 1, 5)
	if err != nil || len(prePage) != 1 || !preMore || !strings.Contains(prePage[0].TextSnippet, "beforeOversizedNeedle") {
		t.Fatalf("expected Read(from_seq=1) to succeed before oversized tail, got page=%+v more=%v err=%v", prePage, preMore, err)
	}
	if _, _, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", "lap://codex/"+beforeOverID, beforeOverID, 2, 1); !errors.Is(err, ErrRawSourceUnavailable) {
		t.Fatalf("expected Read(from_seq=2) on oversized record itself to return ErrRawSourceUnavailable, got %v", err)
	}
	_ = os.Remove(beforeOverFile)

	// 3. P1-3: Codex 2-file watermark safety (A older by 10s fails commit, B newer succeeds -> watermark NOT advanced -> retry recovers A!).
	now := time.Now().UTC()
	fileA := filepath.Join(codexDir, "rollout-2026-12-22T09-59-00-codex-fail-A.jsonl")
	fileB := filepath.Join(codexDir, "rollout-2026-12-22T10-00-00-codex-ok-B.jsonl")
	if err := os.WriteFile(fileA, []byte(
		`{"type":"session_meta","payload":{"id":"codex-fail-A","cwd":"/repo/a"}}`+"\n"+
			`{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"codexFileANeedle"}]}}`+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fileB, []byte(
		`{"type":"session_meta","payload":{"id":"codex-ok-B","cwd":"/repo/b"}}`+"\n"+
			`{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"codexFileBNeedle"}]}}`+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(fileA, now.Add(-10*time.Second), now.Add(-10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(fileB, now, now); err != nil {
		t.Fatal(err)
	}

	dbPath := filepath.Join(tmp, "codex-wm.db")
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Fail ONLY file A's transcript_events insert while letting file B succeed.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`CREATE TRIGGER fail_codex_a BEFORE INSERT ON transcript_events WHEN NEW.session_ref_id = (SELECT id FROM transcript_session_refs WHERE session_uri = 'lap://codex/codex-fail-A') BEGIN SELECT RAISE(ABORT, 'injected fail A'); END;`); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	rep, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}})
	if err != nil || len(rep.Warnings) == 0 {
		t.Fatalf("expected warning from file A failure, rep=%+v err=%v", rep, err)
	}
	if src, err := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark"); err == nil && src != nil {
		t.Fatalf("codex:jsonl:dirwatermark must NOT advance when file A failed commit")
	}

	// Drop trigger and run normal (non-FullScan) SyncAll: file A (10s older than B) MUST be discovered & indexed!
	rawDB, err = sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`DROP TRIGGER fail_codex_a`); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
		t.Fatalf("recovery SyncAll(codex) error: %v", err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, "lap://codex/codex-fail-A"); err != nil || len(evs) != 1 {
		t.Fatalf("expected codex-fail-A recovered on retry, got len=%d err=%v", len(evs), err)
	}
}

func TestPR7ReviewFixes_CodexNoMetaOversizedWatermarkManagedAgyArchivedAndFallback(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	codexHome := filepath.Join(tmp, "codex")
	claudeHome := filepath.Join(tmp, "claude")
	agyBase := filepath.Join(tmp, "gemini")
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-app"))
	t.Setenv("LAP_GEMINI_HOME", agyBase)
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyBase)
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_GROKBOT_HOME", filepath.Join(tmp, "grok"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", filepath.Join(tmp, "grok-as"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("LAP_TRANSCRIPT_RETENTION_DAYS", "")

	// 1. Codex rollout without session_meta: sync + HydrateTranscriptEventText must agree on trailing UUID.
	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "22")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	noMetaUUID := "aaaa1111-2222-3333-4444-555566667777"
	noMetaFile := filepath.Join(codexDir, "rollout-2026-12-22T10-00-00-"+noMetaUUID+".jsonl")
	if err := os.WriteFile(noMetaFile, []byte(
		`{"timestamp":"2026-12-22T10:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"codexNoMetaHydrateNeedle"}]}}`+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}

	// 2. Oversized (>1 MiB) Codex file alongside normal file must NOT wedge codex:jsonl:dirwatermark.
	overFile := filepath.Join(codexDir, "rollout-2026-12-22T10-00-02-bbbb1111-2222-3333-4444-555566667777.jsonl")
	if err := os.WriteFile(overFile, []byte(
		fmt.Sprintf(`{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":%q}]}}`, strings.Repeat("X", maxRawHydrateBytes+256))+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}

	// 3. Codex archived_sessions/ must be discovered by ResolveExactSessionDiskPath and FallbackSearchTranscripts.
	archDir := filepath.Join(codexHome, "archived_sessions")
	if err := os.MkdirAll(archDir, 0o755); err != nil {
		t.Fatal(err)
	}
	archID := "cccc1111-2222-3333-4444-555566667777"
	archFile := filepath.Join(archDir, "rollout-2026-12-20T10-00-00-"+archID+".jsonl")
	if err := os.WriteFile(archFile, []byte(
		`{"type":"session_meta","payload":{"id":"`+archID+`","cwd":"/repo/arch"}}`+"\n"+
			`{"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"archivedCodexNeedle"}]}}`+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(ctx, filepath.Join(tmp, "pr7-fixes.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
		t.Fatalf("SyncAll(codex) error: %v", err)
	}
	noMetaURI := "lap://codex/" + noMetaUUID
	evs, err := st.ListTranscriptEvents(ctx, noMetaURI)
	if err != nil || len(evs) != 1 {
		t.Fatalf("expected no-meta Codex event under %s, got len=%d err=%v", noMetaURI, len(evs), err)
	}
	hydrated, err := HydrateTranscriptEventText(ctx, "codex", evs[0], nil)
	if err != nil || hydrated.Text != "codexNoMetaHydrateNeedle" {
		t.Fatalf("expected no-meta Codex hydration to succeed, got %+v err=%v", hydrated, err)
	}
	if wm, err := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark"); err != nil || wm == nil {
		t.Fatalf("codex:jsonl:dirwatermark must advance despite permanent >1 MiB line in sibling file, wm=%+v err=%v", wm, err)
	}

	if got, err := ResolveExactSessionDiskPath(ctx, "codex", archID); err != nil || got != archFile {
		t.Fatalf("expected archived_sessions Codex file resolved, got=%q err=%v", got, err)
	}
	archHits, _, err := FallbackSearchTranscripts(ctx, store.SearchOpts{Query: "archivedCodexNeedle", Drivers: []string{"codex"}, Limit: 5})
	if err != nil || len(archHits) != 1 || archHits[0].SessionURI != "lap://codex/"+archID {
		t.Fatalf("expected fallback hit in archived_sessions, got hits=%+v err=%v", archHits, err)
	}

	// 4. Managed Antigravity session hydration with ExtractAuthorizedNativeIDs.
	nativeConvID := "conv-native-999"
	managedURI := "lap://antigravity/sess-managed-1"
	agyDir := filepath.Join(agyBase, "antigravity-cli", "brain", nativeConvID, ".system_generated", "logs")
	if err := os.MkdirAll(agyDir, 0o755); err != nil {
		t.Fatal(err)
	}
	agyFile := filepath.Join(agyDir, "transcript.jsonl")
	if err := os.WriteFile(agyFile, []byte(
		`{"type":"USER_INPUT","step_index":1,"created_at":"2026-12-22T10:00:00Z","content":"managedAgyHydrateOk"}`+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       managedURI,
		Driver:           "antigravity",
		Ownership:        "managed",
		Status:           "idle",
		CapabilitiesJSON: fmt.Sprintf(`{"nativeConversationId":%q,"transcriptPath":%q}`, nativeConvID, agyFile),
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := EnsureSessionIndexed(ctx, st, managedURI); err != nil {
		t.Fatalf("EnsureSessionIndexed managed agy: %v", err)
	}
	mEvs, err := st.ListTranscriptEvents(ctx, managedURI)
	if err != nil || len(mEvs) != 1 {
		t.Fatalf("expected 1 managed agy event, got len=%d err=%v", len(mEvs), err)
	}
	if _, err := HydrateTranscriptEventText(ctx, "antigravity", mEvs[0], nil); !errors.Is(err, ErrRawSourceChanged) {
		t.Fatalf("expected unauthorized managed agy hydration to fail with ErrRawSourceChanged, got %v", err)
	}
	mSess, _ := st.GetSessionExact(ctx, managedURI)
	authIDs := ExtractAuthorizedNativeIDs(mSess.CapabilitiesJSON)
	mHydrated, err := HydrateTranscriptEventTextWithOptions(ctx, "antigravity", mEvs[0], nil, HydrateOptions{AuthorizedIDs: authIDs})
	if err != nil || mHydrated.Text != "managedAgyHydrateOk" {
		t.Fatalf("expected authorized managed agy hydration to succeed, got %+v err=%v", mHydrated, err)
	}

	// 5. Malformed Claude line is skipped (not fatal) and JSON-escaped query matches in pure-Go scan.
	claudeDir := filepath.Join(claudeHome, "projects", "-tmp-malformed")
	if err := os.MkdirAll(claudeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	claudeID := "claude-malformed-1"
	claudeFile := filepath.Join(claudeDir, claudeID+".jsonl")
	if err := os.WriteFile(claudeFile, []byte(
		"{not valid json\n"+
			`{"type":"user","sessionId":"`+claudeID+`","uuid":"u1","message":{"role":"user","content":"escaped \"quoted\" needle"}}`+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}
	page, _, err := LoadTranscriptEventsPageFromDisk(ctx, "claude-code", "lap://claude-code/"+claudeID, claudeID, 1, 5)
	if err != nil || len(page) != 1 || page[0].TextSnippet != `escaped "quoted" needle` {
		t.Fatalf("expected malformed Claude line to be skipped cleanly, got page=%+v err=%v", page, err)
	}
	t.Setenv("PATH", "")
	escHits, _, err := FallbackSearchTranscripts(ctx, store.SearchOpts{Query: `escaped "quoted"`, Drivers: []string{"claude-code"}, Limit: 5})
	if err != nil || len(escHits) != 1 || escHits[0].Seq != 1 {
		t.Fatalf("expected pure-Go scan to match JSON-escaped quote needle, got hits=%+v err=%v", escHits, err)
	}
}
