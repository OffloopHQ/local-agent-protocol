package indexer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestClaudeCoworkAuditJSONLAndLocalDesktopSelector(t *testing.T) {
	tmp := t.TempDir()
	claudeHome := filepath.Join(tmp, "claude")
	claudeAppSupport := filepath.Join(tmp, "claude-as")

	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("LAP_CLAUDE_APPSUPPORT", claudeAppSupport)
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "codex"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")

	// 1. Cowork session with local_<id>.json (cliSessionId) + local_<id>/audit.jsonl (no sessionId on JSONL lines)
	coworkOrgDir := filepath.Join(claudeAppSupport, "local-agent-mode-sessions", "acct-1", "org-1")
	coworkLocalID := "local_11111111-aaaa-bbbb-cccc-000000000001"
	coworkCLIID := "aaaa1111-2222-3333-4444-555555555555"
	if err := os.MkdirAll(filepath.Join(coworkOrgDir, coworkLocalID), 0o755); err != nil {
		t.Fatal(err)
	}
	coworkMeta := fmt.Sprintf(`{"sessionId":%q,"cliSessionId":%q,"title":"Cowork Q4 Audit","cwd":%q,"permissionMode":"acceptEdits"}`, coworkLocalID, coworkCLIID, tmp)
	if err := os.WriteFile(filepath.Join(coworkOrgDir, coworkLocalID+".json"), []byte(coworkMeta), 0o644); err != nil {
		t.Fatal(err)
	}
	auditLines := `{"type":"user","message":{"role":"user","content":"Analyze the Q4 revenue spreadsheet"}}` + "\n" +
		`{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"Q4 revenue grew 28% YoY across Cowork segments."}]}}` + "\n"
	auditPath := filepath.Join(coworkOrgDir, coworkLocalID, "audit.jsonl")
	if err := os.WriteFile(auditPath, []byte(auditLines), 0o644); err != nil {
		t.Fatal(err)
	}

	// 2. Non-session noise directories under local-agent-mode-sessions that MUST NOT become fake sessions.
	for _, noiseRel := range []string{
		"skills-plugin/plugin-meta.json",
		"fonts/android.json",
		"rpm/registry.json",
		"outputs/chart.json",
	} {
		np := filepath.Join(claudeAppSupport, "local-agent-mode-sessions", noiseRel)
		if err := os.MkdirAll(filepath.Dir(np), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(np, []byte(`{"name":"not-a-session","version":"1.0"}`), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// 3. Live Claude Desktop Code Tab with ~/.claude/sessions/<pid>.json + claude-code-sessions/.../local_<id>.json
	if err := os.MkdirAll(filepath.Join(claudeHome, "sessions"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(claudeHome, "settings.json"), []byte(`{"crossSessionInbound":"accept"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	codeLocalID := "local_22222222-aaaa-bbbb-cccc-000000000002"
	codeCLIID := "bbbb1111-2222-3333-4444-555555555555"
	codeDesktopDir := filepath.Join(claudeAppSupport, "claude-code-sessions", "acct-1", "org-1")
	if err := os.MkdirAll(codeDesktopDir, 0o755); err != nil {
		t.Fatal(err)
	}
	codeMeta := fmt.Sprintf(`{"sessionId":%q,"cliSessionId":%q,"title":"Desktop Auth Refactor","cwd":%q,"permissionMode":"bypassPermissions"}`, codeLocalID, codeCLIID, tmp)
	if err := os.WriteFile(filepath.Join(codeDesktopDir, codeLocalID+".json"), []byte(codeMeta), 0o644); err != nil {
		t.Fatal(err)
	}
	livePID := os.Getpid()
	liveDesc := fmt.Sprintf(`{"pid":%d,"sessionId":%q,"hostSessionId":%q,"cwd":%q,"name":"auth-refactor-peer","entrypoint":"claude-desktop","status":"idle","peerProtocol":1}`, livePID, codeCLIID, codeLocalID, tmp)
	if err := os.WriteFile(filepath.Join(claudeHome, "sessions", fmt.Sprintf("%d.json", livePID)), []byte(liveDesc), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "lap", "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if _, err := SyncAll(ctx, st, SyncOptions{FullScan: true}); err != nil {
		t.Fatalf("SyncAll: %v", err)
	}

	// Verify bogus "audit" or "android" sessions were NEVER created.
	if bad, err := st.GetSession(ctx, "lap://claude-cowork/audit"); err == nil && bad != nil {
		t.Fatalf("expected NO bogus lap://claude-cowork/audit session, got %+v", bad)
	}
	if bad, err := st.GetSession(ctx, "lap://claude-cowork/android"); err == nil && bad != nil {
		t.Fatalf("expected NO bogus lap://claude-cowork/android session from fonts/android.json, got %+v", bad)
	}

	// Verify Cowork session resolves by canonical URI, bare cliSessionId, bare local_<id>, and lap://claude-cowork/local_<id>!
	wantCoworkURI := "lap://claude-cowork/" + coworkCLIID
	for _, sel := range []string{wantCoworkURI, coworkCLIID, coworkLocalID, "lap://claude-cowork/" + coworkLocalID} {
		got, err := st.GetSession(ctx, sel)
		if err != nil || got == nil || got.SessionURI != wantCoworkURI {
			t.Fatalf("GetSession(%q): got=%+v err=%v, want %s", sel, got, err, wantCoworkURI)
		}
	}

	// Verify Cowork audit.jsonl events were indexed under the canonical Cowork URI and ResolveClaudeTranscriptPath locates audit.jsonl.
	evs, err := st.ListTranscriptEvents(ctx, wantCoworkURI)
	if err != nil || len(evs) < 2 {
		t.Fatalf("expected >=2 indexed Cowork audit.jsonl events on %s, got len=%d err=%v", wantCoworkURI, len(evs), err)
	}
	if resolved := ResolveClaudeTranscriptPath("claude-cowork", coworkCLIID); resolved != auditPath {
		t.Fatalf("ResolveClaudeTranscriptPath(cliSessionId): got %q, want %q", resolved, auditPath)
	}
	if resolved := ResolveClaudeTranscriptPath("claude-cowork", coworkLocalID); resolved != auditPath {
		t.Fatalf("ResolveClaudeTranscriptPath(local_id): got %q, want %q", resolved, auditPath)
	}

	// Verify Claude Desktop Code Tab resolves by local_<id> and advertises claude_peer_push!
	wantCodeURI := "lap://claude-code/" + codeCLIID
	for _, sel := range []string{wantCodeURI, codeLocalID, "lap://claude-code/" + codeLocalID} {
		got, err := st.GetSession(ctx, sel)
		if err != nil || got == nil || got.SessionURI != wantCodeURI {
			t.Fatalf("GetSession(%q): got=%+v err=%v, want %s", sel, got, err, wantCodeURI)
		}
	}
	codeSess, _ := st.GetSession(ctx, wantCodeURI)
	sum := store.SummarizeSession(*codeSess)
	if sum.WakeupCapability != "claude_peer_push" || !sum.CanWakeFromIdle || sum.MessageDelivery != "live_push" || sum.Surface != "desktop" {
		t.Fatalf("expected live Desktop Code Tab summary with claude_peer_push & CanWakeFromIdle=true, got %+v", sum)
	}
}
