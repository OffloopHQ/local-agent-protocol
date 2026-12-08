package cli

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
)

func TestSetupCodexTOMLFallbackAndIdempotency(t *testing.T) {
	tmp := t.TempDir()
	codexHome := filepath.Join(tmp, "codex")
	tomlPath := filepath.Join(codexHome, "config.toml")
	if err := os.MkdirAll(codexHome, 0o755); err != nil {
		t.Fatal(err)
	}
	initial := "model = \"gpt-5\"\n\n[mcp_servers.other]\ncommand = \"other-mcp\"\nargs = []\n"
	if err := os.WriteFile(tomlPath, []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := mergeCodexMCPConfigTOML(tomlPath, "/usr/local/bin/agents-v1"); err != nil {
		t.Fatalf("first merge: %v", err)
	}
	if !isCodexMCPRegistered(tomlPath) {
		t.Fatalf("expected [mcp_servers.lap] to be registered")
	}

	// Second merge updates command path without duplicating sections or clobbering [mcp_servers.other].
	if err := mergeCodexMCPConfigTOML(tomlPath, "/usr/local/bin/agents-v2"); err != nil {
		t.Fatalf("second merge: %v", err)
	}
	rawBytes, err := os.ReadFile(tomlPath)
	if err != nil {
		t.Fatal(err)
	}
	raw := string(rawBytes)
	if strings.Count(raw, "[mcp_servers.lap]") != 1 {
		t.Fatalf("expected exactly one [mcp_servers.lap] section, got:\n%s", raw)
	}
	if !strings.Contains(raw, `[mcp_servers.other]`) || !strings.Contains(raw, `/usr/local/bin/agents-v2`) || strings.Contains(raw, `agents-v1`) {
		t.Fatalf("unexpected merged config.toml:\n%s", raw)
	}
}

func TestSetupClaudeJSONFallbacksPreserveExistingKeys(t *testing.T) {
	tmp := t.TempDir()
	claudeJSON := filepath.Join(tmp, ".claude.json")
	desktopJSON := filepath.Join(tmp, "claude_desktop_config.json")

	if err := os.WriteFile(claudeJSON, []byte(`{"numStartups":42,"mcpServers":{"existing":{"command":"foo"}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(desktopJSON, []byte(`{"deploymentMode":"cloud","preferences":{"theme":"dark"}}`), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := mergeMCPServerJSON(claudeJSON, "lap", "/opt/bin/agents"); err != nil {
		t.Fatalf("merge .claude.json: %v", err)
	}
	if err := mergeMCPServerJSON(desktopJSON, "lap", "/opt/bin/agents"); err != nil {
		t.Fatalf("merge claude_desktop_config.json: %v", err)
	}

	if !isMCPServerRegisteredJSON(claudeJSON, "lap") || !isMCPServerRegisteredJSON(desktopJSON, "lap") {
		t.Fatalf("expected lap registered in both Claude JSON configs")
	}

	var parsed map[string]any
	b, _ := os.ReadFile(claudeJSON)
	if err := json.Unmarshal(b, &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed["numStartups"] != float64(42) {
		t.Fatalf("expected existing numStartups preserved, got %v", parsed["numStartups"])
	}
	servers, _ := parsed["mcpServers"].(map[string]any)
	if _, ok := servers["existing"]; !ok {
		t.Fatalf("expected existing MCP server preserved, got %v", servers)
	}
}

func TestDoctorReadinessDetectsChatGPTCodexAndClaudeDesktopWithoutPATH(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("unix executable mode test")
	}
	tmp := t.TempDir()
	emptyBin := filepath.Join(tmp, "empty-bin")
	_ = os.MkdirAll(emptyBin, 0o755)

	appsDir := filepath.Join(tmp, "Apps")
	chatGPTCodex := filepath.Join(appsDir, "ChatGPT.app", "Contents", "Resources", "codex-cli", "bin", "codex")
	_ = os.MkdirAll(filepath.Dir(chatGPTCodex), 0o755)
	_ = os.WriteFile(chatGPTCodex, []byte("#!/bin/sh\necho 'codex-cli 0.174.0'\n"), 0o755)

	claudeAppSupport := filepath.Join(tmp, "ClaudeAppSupport")
	claudeBundled := filepath.Join(claudeAppSupport, "claude-code", "2.1.335", "claude")
	_ = os.MkdirAll(filepath.Dir(claudeBundled), 0o755)
	_ = os.WriteFile(claudeBundled, []byte("#!/bin/sh\necho '2.1.335 (Claude Code)'\n"), 0o755)

	codexHome := filepath.Join(tmp, "codex-home")
	_ = mergeCodexMCPConfigTOML(filepath.Join(codexHome, "config.toml"), "/opt/bin/agents")

	claudeHome := filepath.Join(tmp, "claude-home")
	_ = mergeClaudeHooksConfig(filepath.Join(claudeHome, "settings.json"), "/opt/bin/agents")
	_ = mergeMCPServerJSON(filepath.Join(claudeHome, ".claude.json"), "lap", "/opt/bin/agents")

	t.Setenv("HOME", tmp)
	t.Setenv("PATH", emptyBin)
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("LAP_CODEX_BIN", "")
	t.Setenv("LAP_CODEX_SKIP_APP_BUNDLE", "")
	t.Setenv("LAP_CODEX_APP_SEARCH_DIRS", appsDir)
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("LAP_CLAUDE_APP_SUPPORT", claudeAppSupport)
	t.Setenv("LAP_CLAUDE_BIN", "")
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "no-agy"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", filepath.Join(tmp, "no-grokbot"))
	t.Setenv("LAP_GROKBOT_HOME", filepath.Join(tmp, "no-grokbot-home"))
	t.Setenv("LAP_GROKBOT_SKIP_APP_BUNDLE", "1")

	rep := collectDeliveryReadiness(context.Background())
	byID := map[string]SurfaceReadiness{}
	for _, s := range rep.Surfaces {
		byID[s.ID] = s
	}

	codexSurf, ok := byID["codex"]
	if !ok || codexSurf.Status != "ready" || codexSurf.ConfigPath != chatGPTCodex || !strings.Contains(codexSurf.Detail, "ChatGPT.app") {
		t.Fatalf("expected codex ready via ChatGPT.app bundle, got %+v", codexSurf)
	}
	claudeSurf, ok := byID["claude-code"]
	if !ok || claudeSurf.Status != "hooks_only" || !strings.Contains(claudeSurf.Detail, "Claude Desktop bundled binary") || !strings.Contains(claudeSurf.Detail, "`lap` MCP registered") {
		t.Fatalf("expected claude-code hooks_only via Desktop bundle + MCP, got %+v", claudeSurf)
	}
}
