package cli

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	lapruntime "github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
)

func TestSetupClaudeHooksIfPresentRefreshAndDoctorReadiness(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_SKILL_PATH", filepath.Join(tmp, "agents-skill", "SKILL.md"))
	t.Setenv("LAP_CLAUDE_SKILL_PATH", filepath.Join(tmp, "claude", "skills", "agents", "SKILL.md"))

	// 1. Before any setup: doctor reports antigravity-app=not_configured, and --if-present is a safe no-op.
	r0 := collectDeliveryReadiness(context.Background())
	findSurface := func(r DeliveryReadinessReport, id string) *SurfaceReadiness {
		for i := range r.Surfaces {
			if r.Surfaces[i].ID == id {
				return &r.Surfaces[i]
			}
		}
		return nil
	}
	if s := findSurface(r0, "antigravity-app"); s == nil || s.Status != "not_configured" {
		t.Fatalf("expected antigravity-app not_configured before setup, got %+v", s)
	}
	if acts := refreshInstalledIntegrations("/usr/local/bin/agents-v1", false); len(acts) != 0 {
		t.Fatalf("expected 0 actions from --if-present on clean host, got %+v", acts)
	}

	// 2. Seed existing Claude settings.json with user settings, then mergeClaudeHooksConfig preserves them!
	claudeSettings := claudeSettingsConfigPath()
	if err := os.MkdirAll(filepath.Dir(claudeSettings), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(claudeSettings, []byte(`{"theme":"dark","hooks":{"PreToolUse":[{"matcher":"Bash","hooks":[{"type":"command","command":"echo user-hook"}]}]}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := mergeClaudeHooksConfig(claudeSettings, "/opt/bin/agents-old"); err != nil {
		t.Fatalf("mergeClaudeHooksConfig: %v", err)
	}
	rawClaude, _ := os.ReadFile(claudeSettings)
	if !strings.Contains(string(rawClaude), `"theme": "dark"`) || !strings.Contains(string(rawClaude), "user-hook") || !strings.Contains(string(rawClaude), "hook-check --event Stop") || !strings.Contains(string(rawClaude), "hook-check --event SessionStart") {
		t.Fatalf("expected preserved user settings + LAP SessionStart & Stop hooks, got:\n%s", string(rawClaude))
	}

	// Verify doctor reports claude-code ready_live_push (claude_peer_push) when crossSessionInbound="accept".
	mockClaude := filepath.Join(tmp, "mock-claude.sh")
	if err := os.WriteFile(mockClaude, []byte("#!/bin/sh\necho '2.1.345 (Claude Code)'\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAP_CLAUDE_BIN", mockClaude)
	var settingsMap map[string]any
	_ = json.Unmarshal(rawClaude, &settingsMap)
	settingsMap["crossSessionInbound"] = "accept"
	withAccept, _ := json.MarshalIndent(settingsMap, "", "  ")
	if err := os.WriteFile(claudeSettings, withAccept, 0o644); err != nil {
		t.Fatal(err)
	}
	rClaude := collectDeliveryReadiness(context.Background())
	if sc := findSurface(rClaude, "claude-code"); sc == nil || sc.Status != "ready_live_push" || sc.WakeupCapability != "claude_peer_push" || !sc.CanWakeFromIdle {
		t.Fatalf("expected claude-code ready_live_push with claude_peer_push, got %+v", sc)
	}

	// 3. Stage Antigravity hooks.json + sidecar.json; verify config.json is NEVER created,
	// and doctor reports staged_needs_one_time_user_opt_in with clear one-time UI action.
	if err := mergeAntigravityHooksConfig(antigravityHooksConfigPath(), "/opt/bin/agents-old"); err != nil {
		t.Fatal(err)
	}
	if err := writeAntigravitySidecarConfig(antigravitySidecarConfigPath(), "/opt/bin/agents-old"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(antigravityConfigDir(), "config.json")); !os.IsNotExist(err) {
		t.Fatalf("setup must NEVER create or modify config.json!")
	}
	r1 := collectDeliveryReadiness(context.Background())
	if s := findSurface(r1, "antigravity-app"); s == nil || s.Status != "staged_needs_one_time_user_opt_in" || s.NextAction == "" {
		t.Fatalf("expected antigravity-app staged_needs_one_time_user_opt_in, got %+v", s)
	}

	// 4. Upgrade auto-refresh (`--if-present`) updates all installed configs to the new binary path
	// while still NEVER writing config.json!
	acts := refreshInstalledIntegrations("/opt/bin/agents-v0.1.5", false)
	if len(acts) < 3 {
		t.Fatalf("expected >=3 refreshed integrations (antigravity-hooks, antigravity-sidecar, claude-hooks), got %+v", acts)
	}
	rawSidecar, _ := os.ReadFile(antigravitySidecarConfigPath())
	if !strings.Contains(string(rawSidecar), "/opt/bin/agents-v0.1.5") {
		t.Fatalf("expected refreshed sidecar.json command path, got:\n%s", string(rawSidecar))
	}
	rawClaude2, _ := os.ReadFile(claudeSettings)
	if !strings.Contains(string(rawClaude2), "/opt/bin/agents-v0.1.5") || strings.Contains(string(rawClaude2), "/opt/bin/agents-old") {
		t.Fatalf("expected refreshed claude settings.json without duplicates, got:\n%s", string(rawClaude2))
	}
	if _, err := os.Stat(filepath.Join(antigravityConfigDir(), "config.json")); !os.IsNotExist(err) {
		t.Fatalf("refreshInstalledIntegrations must NEVER touch config.json!")
	}

	// 5. When live Antigravity App Sidecar socket is running, doctor reports ready_live_push!
	mockAgentAPI := filepath.Join(tmp, "mock-agentapi.sh")
	if err := os.WriteFile(mockAgentAPI, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAP_AGENTAPI_BIN", mockAgentAPI)
	sockDir, err := os.MkdirTemp("", "lap-doc-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	t.Setenv("LAP_ANTIGRAVITY_BRIDGE_SOCK", filepath.Join(sockDir, "b.sock"))

	sidecarCtx, cancel := context.WithCancel(context.Background())
	sidecarDone := make(chan error, 1)
	go func() {
		defer close(sidecarDone)
		sidecarDone <- lapruntime.ServeAntigravitySidecar(sidecarCtx)
	}()
	t.Cleanup(func() {
		cancel()
		<-sidecarDone
	})
	// A missing socket fails the dial immediately. Wait for the actual
	// bridge.ping handshake before asking doctor to assess the live sidecar.
	readyCtx, cancelReady := context.WithTimeout(sidecarCtx, 3*time.Second)
	defer cancelReady()
	for !lapruntime.IsAntigravitySidecarAlive(readyCtx) {
		select {
		case err := <-sidecarDone:
			t.Fatalf("sidecar exited before readiness: %v", err)
		case <-readyCtx.Done():
			t.Fatalf("sidecar did not respond to bridge.ping: %v", readyCtx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	r2 := collectDeliveryReadiness(context.Background())
	s2 := findSurface(r2, "antigravity-app")
	if s2 == nil || s2.Status != "ready_live_push" || s2.WakeupCapability != "antigravity_sidecar_push" || !s2.CanWakeFromIdle {
		b, _ := json.MarshalIndent(r2, "", "  ")
		t.Fatalf("expected antigravity-app ready_live_push, got:\n%s", string(b))
	}
}
