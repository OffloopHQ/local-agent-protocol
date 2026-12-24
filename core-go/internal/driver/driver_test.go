package driver

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func writeFakeBinary(t *testing.T, dir, name, versionOut string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell script fake binaries require unix")
	}
	p := filepath.Join(dir, name)
	script := "#!/bin/sh\necho \"" + versionOut + "\"\necho \"extra line\"\n"
	if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake binary %s: %v", name, err)
	}
	return p
}

func TestLoadManifest(t *testing.T) {
	tmp := t.TempDir()

	validPath := filepath.Join(tmp, "gemini.yaml")
	validYAML := `id: gemini-cli
displayName: Gemini CLI
runtime:
  base: acp
  command: ["gemini", "--acp"]
presence:
  detectBinary: gemini
  mcpConfigPath: ~/.gemini/settings.json
`
	if err := os.WriteFile(validPath, []byte(validYAML), 0o644); err != nil {
		t.Fatalf("write valid manifest: %v", err)
	}
	m, err := LoadManifest(validPath)
	if err != nil {
		t.Fatalf("LoadManifest valid: %v", err)
	}
	if m.ID != "gemini-cli" || m.DisplayName != "Gemini CLI" {
		t.Fatalf("unexpected manifest identity: %+v", m)
	}
	if m.Runtime.Base != "acp" || len(m.Runtime.Command) != 2 || m.Runtime.Command[0] != "gemini" {
		t.Fatalf("unexpected manifest runtime: %+v", m.Runtime)
	}
	if m.Presence.DetectBinary != "gemini" || m.Presence.MCPConfigPath != "~/.gemini/settings.json" {
		t.Fatalf("unexpected manifest presence: %+v", m.Presence)
	}

	// Missing file.
	if _, err := LoadManifest(filepath.Join(tmp, "does-not-exist.yaml")); err == nil {
		t.Fatalf("expected error for missing manifest file")
	}

	// Malformed YAML.
	badPath := filepath.Join(tmp, "bad.yaml")
	if err := os.WriteFile(badPath, []byte("id: [unclosed\n\tbad: :::"), 0o644); err != nil {
		t.Fatalf("write bad manifest: %v", err)
	}
	if _, err := LoadManifest(badPath); err == nil {
		t.Fatalf("expected error for malformed YAML")
	}
}

func TestDriversProbeWithoutBinaries(t *testing.T) {
	tmp := t.TempDir()
	emptyBin := filepath.Join(tmp, "empty-bin")
	if err := os.MkdirAll(emptyBin, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", tmp)
	t.Setenv("PATH", emptyBin)
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "no-codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "no-claude"))
	t.Setenv("LAP_CLAUDE_APP_SUPPORT", filepath.Join(tmp, "no-claude-app"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "no-agy"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", filepath.Join(tmp, "no-grokbot-app"))
	t.Setenv("LAP_GROKBOT_HOME", filepath.Join(tmp, "no-grokbot"))
	t.Setenv("LAP_DSH_HOME", filepath.Join(tmp, "no-dsh"))
	t.Setenv("LAP_CODEX_SKIP_APP_BUNDLE", "1")
	t.Setenv("LAP_CLAUDE_SKIP_APP_BUNDLE", "1")
	t.Setenv("LAP_GROKBOT_SKIP_APP_BUNDLE", "1")
	t.Setenv("LAP_DSH_SKIP_APP_BUNDLE", "1")

	ctx := context.Background()
	probes := DefaultProbes(ctx)
	if len(probes) != 7 {
		t.Fatalf("expected 7 default probes, got %d", len(probes))
	}

	wantIDs := []string{"codex", "claude-code", "opencode", "antigravity", "gemini-cli", "grok-bot", "deepseek-harness"}
	for i, want := range wantIDs {
		if probes[i].ID != want {
			t.Errorf("probe[%d].ID = %q, want %q", i, probes[i].ID, want)
		}
		if probes[i].Installed {
			t.Errorf("probe %q unexpectedly marked installed with empty PATH/HOME: %+v", want, probes[i])
		}
		if probes[i].BinaryPath != "" || probes[i].Version != "" {
			t.Errorf("probe %q expected empty binary/version, got %+v", want, probes[i])
		}
	}

	// Direct ID() checks.
	if (CodexDriver{}).ID() != "codex" ||
		(ClaudeDriver{}).ID() != "claude-code" ||
		(OpenCodeDriver{}).ID() != "opencode" ||
		(AntigravityDriver{}).ID() != "antigravity" ||
		(DeepSeekHarnessDriver{}).ID() != "deepseek-harness" ||
		(ACPDriver{id: "custom"}).ID() != "custom" {
		t.Fatalf("unexpected driver ID()")
	}
}

func TestDriversProbeWithFakeBinariesAndDirs(t *testing.T) {
	tmp := t.TempDir()
	binDir := filepath.Join(tmp, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", tmp)
	t.Setenv("PATH", binDir)
	agyHome := filepath.Join(tmp, "agy-home")
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyHome)

	writeFakeBinary(t, binDir, "codex", "codex 0.42.0")
	writeFakeBinary(t, binDir, "claude", "claude 1.5.0")
	writeFakeBinary(t, binDir, "opencode", "opencode 0.9.1")
	writeFakeBinary(t, binDir, "agy", "agy 2.1.0")
	writeFakeBinary(t, binDir, "gemini", "gemini 0.3.0")
	writeFakeBinary(t, binDir, "dsh", "0.3.0-rc.5")

	// Create expected discovery directories.
	for _, rel := range [][]string{
		{".codex", "sessions"},
		{".codex", "archived_sessions"},
		{".codex", "app-server-daemon"},
		{".claude", "projects"},
		{"Library", "Application Support", "Claude", "claude-code-sessions"},
		{"Library", "Application Support", "Claude", "local-agent-mode-sessions"},
		{".dsh", "sessions"},
		{".dsh", "storages", "session_projcache", "sessions"},
	} {
		if err := os.MkdirAll(filepath.Join(append([]string{tmp}, rel...)...), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	agyAppDir := filepath.Join(agyHome, "antigravity")
	if err := os.MkdirAll(filepath.Join(agyAppDir, "brain"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agyAppDir, "conversation_summaries.db"), []byte("stub"), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	codexRes := (CodexDriver{}).Probe(ctx)
	if !codexRes.Installed || codexRes.Version != "codex 0.42.0" {
		t.Fatalf("CodexDriver probe unexpected: %+v", codexRes)
	}
	if len(codexRes.Transcripts) != 2 {
		t.Fatalf("CodexDriver expected 2 transcript dirs, got %v", codexRes.Transcripts)
	}
	if !slices.Contains(codexRes.Channels, "app-server-daemon:present") {
		t.Fatalf("CodexDriver expected app-server-daemon:present channel, got %v", codexRes.Channels)
	}

	claudeRes := (ClaudeDriver{}).Probe(ctx)
	if !claudeRes.Installed || claudeRes.Version != "claude 1.5.0" || len(claudeRes.Transcripts) != 3 {
		t.Fatalf("ClaudeDriver probe unexpected: %+v", claudeRes)
	}

	ocRes := (OpenCodeDriver{}).Probe(ctx)
	if !ocRes.Installed || ocRes.Version != "opencode 0.9.1" {
		t.Fatalf("OpenCodeDriver probe unexpected: %+v", ocRes)
	}

	agyRes := (AntigravityDriver{}).Probe(ctx)
	if !agyRes.Installed || agyRes.Version != "agy 2.1.0" || len(agyRes.Transcripts) != 2 {
		t.Fatalf("AntigravityDriver probe unexpected: %+v", agyRes)
	}

	acpRes := (ACPDriver{id: "gemini-cli", displayName: "Gemini CLI", binary: "gemini"}).Probe(ctx)
	if !acpRes.Installed || acpRes.Version != "gemini 0.3.0" {
		t.Fatalf("ACPDriver probe unexpected: %+v", acpRes)
	}

	dshRes := (DeepSeekHarnessDriver{}).Probe(ctx)
	if !dshRes.Installed || dshRes.Version != "0.3.0-rc.5" || len(dshRes.Transcripts) != 2 {
		t.Fatalf("DeepSeekHarnessDriver probe unexpected: %+v", dshRes)
	}
}

func TestAntigravityProbeFallbacks(t *testing.T) {
	ctx := context.Background()

	// Case 1: agy not on PATH, present in ~/.local/bin/agy.
	tmp1 := t.TempDir()
	emptyBin := filepath.Join(tmp1, "empty-bin")
	localBin := filepath.Join(tmp1, ".local", "bin")
	if err := os.MkdirAll(emptyBin, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(localBin, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFakeBinary(t, localBin, "agy", "agy 2.2.0-local")
	t.Setenv("HOME", tmp1)
	t.Setenv("PATH", emptyBin)
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp1, "missing-agy"))

	res1 := (AntigravityDriver{}).Probe(ctx)
	if !res1.Installed || !strings.HasSuffix(res1.BinaryPath, filepath.Join(".local", "bin", "agy")) || res1.Version != "agy 2.2.0-local" {
		t.Fatalf("expected ~/.local/bin/agy fallback, got %+v", res1)
	}

	// Case 2: no agy binary anywhere, but LAP_ANTIGRAVITY_HOME/antigravity-ide dir exists.
	tmp2 := t.TempDir()
	t.Setenv("HOME", tmp2)
	t.Setenv("PATH", emptyBin)
	agyHome := filepath.Join(tmp2, "agy-dir-only")
	if err := os.MkdirAll(filepath.Join(agyHome, "antigravity-ide", "brain"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyHome)

	res2 := (AntigravityDriver{}).Probe(ctx)
	if !res2.Installed || res2.BinaryPath != "" || len(res2.Transcripts) != 1 {
		t.Fatalf("expected dir-only Antigravity detection, got %+v", res2)
	}
}
