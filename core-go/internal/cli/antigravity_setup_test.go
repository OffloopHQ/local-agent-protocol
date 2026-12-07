package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSetupAntigravityHooksAndOptInSidecarWithoutAutoEnable(t *testing.T) {
	tmp := t.TempDir()
	home := filepath.Join(tmp, "home")
	geminiDir := filepath.Join(home, ".gemini")
	if err := os.MkdirAll(filepath.Join(geminiDir, "antigravity"), 0o755); err != nil {
		t.Fatalf("mkdir gemini: %v", err)
	}

	// Pre-populate an existing hooks.json using the official Antigravity named-hook map format.
	existingHooks := map[string]any{
		"my-existing-hook": map[string]any{
			"SessionStart": []any{
				map[string]any{
					"type":    "command",
					"command": "echo hello",
				},
			},
		},
	}
	hooksPath := filepath.Join(geminiDir, "config", "hooks.json")
	if err := os.MkdirAll(filepath.Dir(hooksPath), 0o755); err != nil {
		t.Fatalf("mkdir config: %v", err)
	}
	b, _ := json.MarshalIndent(existingHooks, "", "  ")
	if err := os.WriteFile(hooksPath, b, 0o600); err != nil {
		t.Fatalf("write existing hooks.json: %v", err)
	}

	binPath := "/usr/local/bin/agents"
	if err := mergeAntigravityHooksConfig(hooksPath, binPath); err != nil {
		t.Fatalf("mergeAntigravityHooksConfig: %v", err)
	}
	sidecarPath := filepath.Join(geminiDir, "config", "sidecars", "lap-bridge", "sidecar.json")
	if err := writeAntigravitySidecarConfig(sidecarPath, binPath); err != nil {
		t.Fatalf("writeAntigravitySidecarConfig: %v", err)
	}

	// 1. Structurally validate hooks.json:
	//    - Preserves my-existing-hook
	//    - Uses direct handler array under SessionStart/PreInvocation/Stop (no extra {"hooks": [...]} wrapper)
	hooksRaw, err := os.ReadFile(hooksPath)
	if err != nil {
		t.Fatalf("read hooks.json: %v", err)
	}
	var parsed map[string]map[string][]map[string]any
	if err := json.Unmarshal(hooksRaw, &parsed); err != nil {
		t.Fatalf("unmarshal hooks.json: %v\nraw=%s", err, string(hooksRaw))
	}
	if _, ok := parsed["my-existing-hook"]; !ok {
		t.Fatalf("existing hook was clobbered: %s", string(hooksRaw))
	}
	lapHook, ok := parsed["lap-peer-inbox"]
	if !ok {
		t.Fatalf("missing lap-peer-inbox entry: %s", string(hooksRaw))
	}
	for _, ev := range []string{"SessionStart", "PreInvocation", "Stop"} {
		handlers := lapHook[ev]
		if len(handlers) != 1 {
			t.Fatalf("expected 1 direct handler for %s, got %+v", ev, handlers)
		}
		if _, hasWrapper := handlers[0]["hooks"]; hasWrapper {
			t.Fatalf("%s must use a direct handler list (not wrapped in {\"hooks\": [...]}) per Antigravity hooks.md", ev)
		}
		cmd, _ := handlers[0]["command"].(string)
		if !strings.Contains(cmd, "hook-check --event "+ev) {
			t.Fatalf("unexpected %s command: %q", ev, cmd)
		}
		if typ, _ := handlers[0]["type"].(string); typ != "command" {
			t.Fatalf("expected type=command for %s, got %q", ev, typ)
		}
	}

	// 2. Verify sidecar.json points to __internal antigravity-sidecar.
	sidecarRaw, err := os.ReadFile(sidecarPath)
	if err != nil {
		t.Fatalf("read sidecar.json: %v", err)
	}
	if !strings.Contains(string(sidecarRaw), `"antigravity-sidecar"`) || !strings.Contains(string(sidecarRaw), `"LAP Peer Wakeup Bridge"`) {
		t.Fatalf("unexpected sidecar.json: %s", string(sidecarRaw))
	}

	// 3. CRITICAL consent invariant: NEVER create or modify config.json or user_config.json!
	for _, forbidden := range []string{
		filepath.Join(geminiDir, "config", "config.json"),
		filepath.Join(geminiDir, "config", "user_config.json"),
		filepath.Join(geminiDir, "antigravity", "config.json"),
		filepath.Join(geminiDir, "antigravity", "user_config.json"),
	} {
		if _, err := os.Stat(forbidden); err == nil {
			t.Fatalf("setup MUST NOT auto-enable sidecar by creating %s", forbidden)
		}
	}
}
