package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
)

func TestDeepSeekHarnessSetupIdempotentAndPreservesExistingYAML(t *testing.T) {
	tmp := t.TempDir()
	dshHome := filepath.Join(tmp, ".dsh")
	desktopDir := filepath.Join(dshHome, "profiles", "desktop")
	webDir := filepath.Join(dshHome, "profiles", "web")
	if err := os.MkdirAll(desktopDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(webDir, 0o755); err != nil {
		t.Fatal(err)
	}

	existingDesktop := `# user comment
- id: ui-chat
  name: "@deepseek-ai/dsh-client-ui-chat"
  config:
    transcriptView: standard
- id: custom-js
  config:
    root: !!js dshHomePath('custom')
`
	desktopPatch := filepath.Join(desktopDir, "cordis.patch.yml")
	webPatch := filepath.Join(webDir, "cordis.patch.yml")
	if err := os.WriteFile(desktopPatch, []byte(existingDesktop), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(webPatch, []byte("[]\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("LAP_SKILL_PATH", filepath.Join(tmp, "skills", "agents", "SKILL.md"))
	t.Setenv("LAP_DSH_HOME", dshHome)
	t.Setenv("LAP_DSH_SKIP_APP_BUNDLE", "1")

	// 1. Run `agents setup --deepseek-harness --json`.
	if err := mergeDeepSeekHarnessMCPConfigYAML(desktopPatch, "/usr/local/bin/agents"); err != nil {
		t.Fatalf("merge desktop patch: %v", err)
	}
	if err := mergeDeepSeekHarnessMCPConfigYAML(webPatch, "/usr/local/bin/agents"); err != nil {
		t.Fatalf("merge web patch: %v", err)
	}

	if !isDeepSeekHarnessMCPRegistered(desktopPatch) {
		t.Fatalf("expected desktop patch to register lap MCP")
	}
	if !isDeepSeekHarnessMCPRegistered(webPatch) {
		t.Fatalf("expected web patch to register lap MCP")
	}

	rawDesktop, err := os.ReadFile(desktopPatch)
	if err != nil {
		t.Fatal(err)
	}
	text := string(rawDesktop)
	if !strings.Contains(text, "ui-chat") || !strings.Contains(text, "!!js") || !strings.Contains(text, "mcp-server-lap") || !strings.Contains(text, "/usr/local/bin/agents") {
		t.Fatalf("desktop patch missing expected preserved or inserted entries:\n%s", text)
	}

	// 2. Re-run with new binary path -> must update in place without duplicating mcp-server-lap.
	if err := mergeDeepSeekHarnessMCPConfigYAML(desktopPatch, "/opt/bin/agents"); err != nil {
		t.Fatalf("second merge desktop patch: %v", err)
	}
	rawDesktop2, err := os.ReadFile(desktopPatch)
	if err != nil {
		t.Fatal(err)
	}
	text2 := string(rawDesktop2)
	if strings.Count(text2, "mcp-server-lap") != 1 {
		t.Fatalf("expected exactly 1 mcp-server-lap entry after idempotent update, got:\n%s", text2)
	}
	if !strings.Contains(text2, "/opt/bin/agents") || strings.Contains(text2, "/usr/local/bin/agents") {
		t.Fatalf("expected command updated in place:\n%s", text2)
	}

	// 3. Upgrade-safe refresh (`--if-present`) refreshes registered profiles.
	actions := refreshInstalledIntegrationsWithOptions("/opt/v2/agents", false, false)
	foundDesktop := false
	for _, a := range actions {
		if a["target"] == "deepseek-harness-desktop-mcp" && a["applied"] == true {
			foundDesktop = true
		}
	}
	if !foundDesktop {
		t.Fatalf("expected deepseek-harness-desktop-mcp in --if-present refresh actions, got %+v", actions)
	}
}

func TestDeepSeekHarnessDoctorReadiness(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("shell script fake dsh binary requires unix")
	}
	tmp := t.TempDir()
	binDir := filepath.Join(tmp, "bin")
	dshHome := filepath.Join(tmp, ".dsh")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dshHome, "sessions"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dshHome, "profiles", "desktop"), 0o755); err != nil {
		t.Fatal(err)
	}
	fakeDSH := filepath.Join(binDir, "dsh")
	if err := os.WriteFile(fakeDSH, []byte("#!/bin/sh\necho 0.3.0-rc.5\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("LAP_DSH_HOME", dshHome)
	t.Setenv("LAP_DSH_BIN", fakeDSH)
	t.Setenv("LAP_DSH_SKIP_APP_BUNDLE", "1")
	t.Setenv("LAP_SKILL_PATH", filepath.Join(tmp, "skills", "agents", "SKILL.md"))

	// Run setup --deepseek-harness via cobra command.
	cmd := newSetupCmd()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--deepseek-harness", "--json"})
	// Capture stdout because printJSON writes to os.Stdout.
	origStdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	runErr := cmd.Execute()
	_ = w.Close()
	os.Stdout = origStdout
	if runErr != nil {
		t.Fatalf("setup --deepseek-harness failed: %v", runErr)
	}
	var setupBuf bytes.Buffer
	_, _ = setupBuf.ReadFrom(r)
	_ = r.Close()

	var plan map[string]any
	if err := json.Unmarshal(setupBuf.Bytes(), &plan); err != nil {
		t.Fatalf("decode setup output: %v\n%s", err, setupBuf.String())
	}

	surf, ok := collectDeepSeekHarnessReadiness()
	if !ok {
		t.Fatalf("expected collectDeepSeekHarnessReadiness to detect dsh")
	}
	if surf.Driver != "deepseek-harness" || surf.Status != "ready" || !surf.CanSendTurn {
		t.Fatalf("unexpected readiness surface: %+v", surf)
	}
	if !strings.Contains(surf.Detail, "desktop profile(s)") {
		t.Fatalf("expected MCP registration noted in detail, got %q", surf.Detail)
	}
}
