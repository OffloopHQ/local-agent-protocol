package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	lapruntime "github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/skill"
)

type PlatformReadiness struct {
	OS                  string `json:"os"`
	Arch                string `json:"arch"`
	PeerSocketTransport string `json:"peerSocketTransport"`
	RuntimeDir          string `json:"runtimeDir"`
	RuntimeDirWritable  bool   `json:"runtimeDirWritable"`
}

type SurfaceReadiness struct {
	ID                  string `json:"id"`
	Driver              string `json:"driver"`
	Surface             string `json:"surface"`
	Status              string `json:"status"` // ready | ready_live_push | opt_in_enabled_awaiting_app_reload | staged_needs_one_time_user_opt_in | hooks_only | missing_cli | not_configured
	WakeupCapability    string `json:"wakeupCapability"`
	CanWakeFromIdle     bool   `json:"canWakeFromIdle"`
	CanSendTurn         bool   `json:"canSendTurn"`
	BusyTurnAutoDeliver bool   `json:"busyTurnAutoDeliver"`
	ConfigPath          string `json:"configPath,omitempty"`
	Detail              string `json:"detail"`
	NextAction          string `json:"nextAction,omitempty"`
}

type DeliveryReadinessReport struct {
	Platform PlatformReadiness  `json:"platform"`
	Surfaces []SurfaceReadiness `json:"surfaces"`
}

func claudeConfigDir() string {
	if v := strings.TrimSpace(os.Getenv("LAP_CLAUDE_HOME")); v != "" {
		return filepath.Clean(v)
	}
	if v := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); v != "" {
		return filepath.Clean(v)
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	return filepath.Join(home, ".claude")
}

func claudeSettingsConfigPath() string {
	dir := claudeConfigDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "settings.json")
}

func fileContainsJSONKey(path, key string) bool {
	data, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	var root map[string]any
	if json.Unmarshal(data, &root) != nil {
		return false
	}
	_, ok := root[key]
	return ok
}

func isAntigravityMCPRegistered(mcpPath string) bool {
	data, err := os.ReadFile(mcpPath)
	if err != nil {
		return false
	}
	var root map[string]any
	if json.Unmarshal(data, &root) != nil {
		return false
	}
	servers, _ := root["mcpServers"].(map[string]any)
	_, ok := servers["lap"]
	return ok
}

func isAntigravityHooksConfigured(hooksPath string) bool {
	data, err := os.ReadFile(hooksPath)
	if err != nil {
		return false
	}
	var root map[string]any
	if json.Unmarshal(data, &root) != nil {
		return false
	}
	entry, ok := root["lap-peer-inbox"].(map[string]any)
	if !ok {
		return false
	}
	if enabled, has := entry["enabled"].(bool); has && !enabled {
		return false
	}
	return true
}

// isAntigravitySidecarEnabledReadOnly checks the boolean enabled flag for "lap-bridge" in
// ~/.gemini/config/config.json strictly read-only (NEVER writes config.json).
func isAntigravitySidecarEnabledReadOnly() bool {
	dir := antigravityConfigDir()
	if dir == "" {
		return false
	}
	data, err := os.ReadFile(filepath.Join(dir, "config.json"))
	if err != nil {
		return false
	}
	var root map[string]any
	if json.Unmarshal(data, &root) != nil {
		return false
	}
	sidecars, _ := root["sidecars"].(map[string]any)
	entry, _ := sidecars["lap-bridge"].(map[string]any)
	enabled, _ := entry["enabled"].(bool)
	return enabled
}

func isClaudeHooksConfigured(settingsPath string) bool {
	data, err := os.ReadFile(settingsPath)
	if err != nil {
		return false
	}
	return strings.Contains(string(data), "hook-check")
}

// mergeClaudeHooksConfig merges LAP hook-check handlers (UserPromptSubmit, PreToolUse, Stop) into
// ~/.claude/settings.json idempotently while preserving all existing user settings and hooks.
func mergeClaudeHooksConfig(settingsPath, exe string) error {
	if strings.TrimSpace(settingsPath) == "" {
		return fmt.Errorf("cannot resolve Claude Code settings.json path")
	}
	if err := os.MkdirAll(filepath.Dir(settingsPath), 0o755); err != nil {
		return err
	}
	root := map[string]any{}
	if data, err := os.ReadFile(settingsPath); err == nil && len(strings.TrimSpace(string(data))) > 0 {
		if err := json.Unmarshal(data, &root); err != nil {
			return fmt.Errorf("parse existing %s: %w", settingsPath, err)
		}
	}
	hooksMap, _ := root["hooks"].(map[string]any)
	if hooksMap == nil {
		hooksMap = map[string]any{}
	}

	upsertEvent := func(eventName, matcher string) {
		desiredCmd := fmt.Sprintf("%q hook-check --event %s", exe, eventName)
		lapBlock := map[string]any{
			"hooks": []map[string]any{{
				"type":    "command",
				"command": desiredCmd,
			}},
		}
		if matcher != "" {
			lapBlock["matcher"] = matcher
		}

		existing, _ := hooksMap[eventName].([]any)
		updated := make([]any, 0, len(existing)+1)
		replaced := false
		for _, item := range existing {
			if rawBytes, err := json.Marshal(item); err == nil && strings.Contains(string(rawBytes), "hook-check") {
				if !replaced {
					updated = append(updated, lapBlock)
					replaced = true
				}
				continue
			}
			updated = append(updated, item)
		}
		if !replaced {
			updated = append(updated, lapBlock)
		}
		hooksMap[eventName] = updated
	}

	upsertEvent("UserPromptSubmit", "")
	upsertEvent("PreToolUse", "*")
	upsertEvent("Stop", "")

	root["hooks"] = hooksMap
	encoded, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	return os.WriteFile(settingsPath, encoded, 0o644)
}

// refreshInstalledIntegrations updates ONLY already-installed, non-privileged LAP integration
// definitions (Skill stubs, Antigravity hooks.json & sidecar.json, Claude settings.json hooks).
// It NEVER writes ~/.gemini/config/config.json or enables privileged host permissions.
func refreshInstalledIntegrations(exe string, dryRun bool) []map[string]any {
	return refreshInstalledIntegrationsWithOptions(exe, dryRun, true)
}

func refreshInstalledIntegrationsWithOptions(exe string, dryRun, includeSkill bool) []map[string]any {
	actions := []map[string]any{}
	if strings.TrimSpace(exe) == "" {
		if resolved, err := os.Executable(); err == nil && strings.TrimSpace(resolved) != "" {
			exe = resolved
		} else {
			exe = "agents"
		}
	}

	// 1. Refresh existing Skill stubs (when includeSkill is true).
	if includeSkill {
		if stubPath, err := paths.SkillStubPath(); err == nil {
			if _, sErr := os.Stat(stubPath); sErr == nil {
				applied := false
				var note string
				if !dryRun {
					if wErr := os.WriteFile(stubPath, []byte(skill.StubMarkdown()), 0o644); wErr != nil {
						note = wErr.Error()
					} else {
						applied = true
					}
				}
				actions = append(actions, map[string]any{"target": "agents-skill", "path": stubPath, "applied": applied, "note": note})
			}
		}
		if cp := claudeSkillStubPath(); cp != "" {
			if _, sErr := os.Stat(cp); sErr == nil {
				applied := false
				var note string
				if !dryRun {
					if wErr := os.WriteFile(cp, []byte(skill.StubMarkdown()), 0o644); wErr != nil {
						note = wErr.Error()
					} else {
						applied = true
					}
				}
				actions = append(actions, map[string]any{"target": "claude-skill", "path": cp, "applied": applied, "note": note})
			}
		}
	}

	// 2. Refresh Antigravity hooks.json & staged sidecar.json if LAP is already wired into Antigravity.
	mcpPath := antigravityMCPConfigPath()
	hooksPath := antigravityHooksConfigPath()
	sidecarPath := antigravitySidecarConfigPath()
	agyAlreadyInstalled := isAntigravityMCPRegistered(mcpPath) || isAntigravityHooksConfigured(hooksPath)
	if !agyAlreadyInstalled && sidecarPath != "" {
		if _, err := os.Stat(sidecarPath); err == nil {
			agyAlreadyInstalled = true
		}
	}
	if agyAlreadyInstalled {
		hooksApplied := false
		var hooksNote string
		if !dryRun {
			if err := mergeAntigravityHooksConfig(hooksPath, exe); err != nil {
				hooksNote = err.Error()
			} else {
				hooksApplied = true
			}
		}
		actions = append(actions, map[string]any{"target": "antigravity-hooks", "path": hooksPath, "applied": hooksApplied, "note": hooksNote})

		sidecarApplied := false
		sidecarNote := "refreshed staged definition (never modifies config.json)"
		if !dryRun {
			if err := writeAntigravitySidecarConfig(sidecarPath, exe); err != nil {
				sidecarNote = err.Error()
			} else {
				sidecarApplied = true
			}
		}
		actions = append(actions, map[string]any{"target": "antigravity-sidecar", "path": sidecarPath, "applied": sidecarApplied, "note": sidecarNote})
	}

	// 3. Refresh Claude Code hooks in ~/.claude/settings.json only if LAP hook-check is already present.
	claudeSettings := claudeSettingsConfigPath()
	if claudeSettings != "" && isClaudeHooksConfigured(claudeSettings) {
		applied := false
		var note string
		if !dryRun {
			if err := mergeClaudeHooksConfig(claudeSettings, exe); err != nil {
				note = err.Error()
			} else {
				applied = true
			}
		}
		actions = append(actions, map[string]any{"target": "claude-hooks", "path": claudeSettings, "applied": applied, "note": note})
	}

	return actions
}

func collectDeliveryReadiness(ctx context.Context) DeliveryReadinessReport {
	rtDir := paths.RuntimeDir()
	rtWritable := false
	if err := paths.EnsureDir(rtDir); err == nil {
		probeFile := filepath.Join(rtDir, fmt.Sprintf(".probe-%d", os.Getpid()))
		if os.WriteFile(probeFile, []byte("ok"), 0o600) == nil {
			rtWritable = true
			_ = os.Remove(probeFile)
		}
	}
	transport := "af_unix_0600"
	if goruntime.GOOS == "windows" {
		transport = "af_unix_user_acl"
	}

	surfaces := make([]SurfaceReadiness, 0, 8)

	// 1. Managed PeerHost (.sock) — universal across all drivers & macOS/Linux/Windows.
	peerStatus := "ready"
	peerDetail := "Managed sessions (`agent_spawn` / `agents spawn --bg`) push live over per-session `.sock` with zero global daemon."
	if !rtWritable {
		peerStatus = "not_configured"
		peerDetail = "Runtime socket directory is not writable: " + rtDir
	}
	surfaces = append(surfaces, SurfaceReadiness{
		ID:                  "managed-peer",
		Driver:              "all",
		Surface:             "managed",
		Status:              peerStatus,
		WakeupCapability:    "live_socket_push",
		CanWakeFromIdle:     rtWritable,
		CanSendTurn:         true,
		BusyTurnAutoDeliver: true,
		ConfigPath:          rtDir,
		Detail:              peerDetail,
	})

	// 2. OpenAI Codex (CLI & Desktop).
	codexBin, codexErr := exec.LookPath("codex")
	if codexErr == nil {
		surfaces = append(surfaces, SurfaceReadiness{
			ID:                  "codex",
			Driver:              "codex",
			Surface:             "cli+desktop",
			Status:              "ready",
			WakeupCapability:    "codex_queue_resume",
			CanWakeFromIdle:     true,
			CanSendTurn:         true,
			BusyTurnAutoDeliver: true,
			ConfigPath:          codexBin,
			Detail:              "Native `codex queue --thread <id> --resume` wakes idle/busy Codex threads automatically on `delivery=auto`.",
		})
	} else {
		surfaces = append(surfaces, SurfaceReadiness{
			ID:                  "codex",
			Driver:              "codex",
			Surface:             "cli+desktop",
			Status:              "missing_cli",
			WakeupCapability:    "none",
			CanWakeFromIdle:     false,
			CanSendTurn:         false,
			BusyTurnAutoDeliver: false,
			Detail:              "`codex` CLI not found on PATH; observed Codex messages fall back to durable SQLite mailbox.",
			NextAction:          "Install Codex CLI and run `agents setup --codex`.",
		})
	}

	// 3. Antigravity App (Sidecar + Hooks).
	hooksPath := antigravityHooksConfigPath()
	sidecarPath := antigravitySidecarConfigPath()
	hooksOK := isAntigravityHooksConfigured(hooksPath)
	_, sidecarStatErr := os.Stat(sidecarPath)
	sidecarStaged := sidecarStatErr == nil
	sidecarEnabled := isAntigravitySidecarEnabledReadOnly()
	sidecarAlive := lapruntime.IsAntigravitySidecarAlive(ctx)

	agyApp := SurfaceReadiness{
		ID:         "antigravity-app",
		Driver:     "antigravity",
		Surface:    "app",
		ConfigPath: sidecarPath,
	}
	switch {
	case sidecarAlive:
		agyApp.Status = "ready_live_push"
		agyApp.WakeupCapability = "antigravity_sidecar_push"
		agyApp.CanWakeFromIdle = true
		agyApp.BusyTurnAutoDeliver = true
		agyApp.Detail = "User-enabled `LAP Peer Wakeup Bridge` Sidecar is live (`agentapi send-message`); wakes idle App conversations and queues into busy turns with zero UI."
	case sidecarEnabled:
		agyApp.Status = "opt_in_enabled_awaiting_app_reload"
		if hooksOK {
			agyApp.WakeupCapability = "antigravity_hook_next_turn"
			agyApp.BusyTurnAutoDeliver = true
		} else {
			agyApp.WakeupCapability = "none"
		}
		agyApp.Detail = "`lap-bridge` is enabled in config.json but its bridge socket is not yet listening."
		agyApp.NextAction = "Open or reload Antigravity App so its Sidecar supervisor launches `LAP Peer Wakeup Bridge`."
	case sidecarStaged:
		agyApp.Status = "staged_needs_one_time_user_opt_in"
		if hooksOK {
			agyApp.WakeupCapability = "antigravity_hook_next_turn"
			agyApp.BusyTurnAutoDeliver = true
		} else {
			agyApp.WakeupCapability = "none"
		}
		agyApp.Detail = "Sidecar definition is staged (`hooks.json` active for in-turn/next-turn delivery), awaiting explicit one-time user opt-in for idle App wakeup."
		agyApp.NextAction = "One-time opt-in: open Antigravity App -> Automations / Sidecars -> enable 'LAP Peer Wakeup Bridge'."
	case hooksOK:
		agyApp.Status = "hooks_only"
		agyApp.WakeupCapability = "antigravity_hook_next_turn"
		agyApp.BusyTurnAutoDeliver = true
		agyApp.Detail = "`hooks.json` is active (injects on SessionStart/PreInvocation/Stop); Sidecar definition not staged yet."
		agyApp.NextAction = "Run `agents setup --antigravity` to stage `sidecar.json`, then enable 'LAP Peer Wakeup Bridge' once in Antigravity App."
	default:
		agyApp.Status = "not_configured"
		agyApp.WakeupCapability = "none"
		agyApp.Detail = "Antigravity hooks.json and sidecar.json are not installed; App messages fall back to durable SQLite mailbox."
		agyApp.NextAction = "Run `agents setup --antigravity` (then optionally enable 'LAP Peer Wakeup Bridge' once in Antigravity App for idle wakeup)."
	}
	surfaces = append(surfaces, agyApp)

	// 4. Antigravity IDE (Hooks only — IDE does not support Sidecars).
	agyIDE := SurfaceReadiness{
		ID:         "antigravity-ide",
		Driver:     "antigravity",
		Surface:    "ide",
		ConfigPath: hooksPath,
	}
	if hooksOK {
		agyIDE.Status = "hooks_only"
		agyIDE.WakeupCapability = "antigravity_hook_next_turn"
		agyIDE.BusyTurnAutoDeliver = true
		agyIDE.Detail = "`hooks.json` injects mail on active/next IDE turns; Antigravity IDE does not support Sidecars (cannot wake externally from idle)."
	} else {
		agyIDE.Status = "not_configured"
		agyIDE.WakeupCapability = "none"
		agyIDE.Detail = "`hooks.json` not installed; Antigravity IDE does not support Sidecars."
		agyIDE.NextAction = "Run `agents setup --antigravity` to enable `hooks.json` next-turn & pre-stop injection."
	}
	surfaces = append(surfaces, agyIDE)

	// 5. Antigravity CLI (`agy`).
	agyBin := findAntigravityCLI()
	if agyBin != "" {
		cliStatus := "ready"
		cliCap := "none"
		if hooksOK {
			cliCap = "antigravity_hook_next_turn"
		}
		surfaces = append(surfaces, SurfaceReadiness{
			ID:                  "antigravity-cli",
			Driver:              "antigravity",
			Surface:             "cli",
			Status:              cliStatus,
			WakeupCapability:    cliCap,
			CanWakeFromIdle:     false,
			CanSendTurn:         true,
			BusyTurnAutoDeliver: hooksOK,
			ConfigPath:          agyBin,
			Detail:              "Supports headless `agy --resume` (`agent_send(mode='turn')`) and live `.sock` push when spawned as a managed PeerHost.",
		})
	} else {
		surfaces = append(surfaces, SurfaceReadiness{
			ID:               "antigravity-cli",
			Driver:           "antigravity",
			Surface:          "cli",
			Status:           "missing_cli",
			WakeupCapability: "none",
			Detail:           "`agy` CLI not found on PATH.",
		})
	}

	// 6. Claude Code (CLI & Desktop Code Tab).
	claudeBin, claudeBinSource := lapruntime.ResolveClaudeBinaryDetail()
	claudeSettings := claudeSettingsConfigPath()
	claudeHooksOK := isClaudeHooksConfigured(claudeSettings)
	claudeAuth := lapruntime.ClaudeAuthStatus{}
	if claudeBin != "" && (strings.TrimSpace(os.Getenv("LAP_HOME")) == "" || strings.TrimSpace(os.Getenv("LAP_CLAUDE_BIN")) != "") {
		claudeAuth = lapruntime.ProbeClaudeAuthStatus(ctx, claudeBin)
	}
	canSendClaudeTurn := claudeBin != "" && (!claudeAuth.Checked || claudeAuth.LoggedIn)
	claudeReadiness := SurfaceReadiness{
		ID:                  "claude-code",
		Driver:              "claude-code",
		Surface:             "cli+desktop",
		CanSendTurn:         canSendClaudeTurn,
		BusyTurnAutoDeliver: claudeHooksOK,
		ConfigPath:          claudeSettings,
	}
	binNote := ""
	if claudeBinSource == "desktop_bundle" {
		binNote = fmt.Sprintf(" (discovered Claude Desktop bundled binary at %s)", claudeBin)
	}
	switch {
	case claudeHooksOK && claudeBin != "" && claudeAuth.Checked && !claudeAuth.LoggedIn:
		claudeReadiness.Status = "hooks_only"
		claudeReadiness.WakeupCapability = "claude_hook_next_turn"
		claudeReadiness.Detail = "`~/.claude/settings.json` LAP hooks active for Claude Desktop & CLI (UserPromptSubmit/PreToolUse injection + Stop busy-turn continuation)" + binNote + "; standalone headless `claude -p` CLI auth is logged out (Desktop tabs use Desktop-injected session auth)."
		claudeReadiness.NextAction = "Run `claude auth login` if you also want headless `agent_send(mode='turn')` / `agent_spawn(driver='claude-code')`."
	case claudeHooksOK:
		claudeReadiness.Status = "hooks_only"
		claudeReadiness.WakeupCapability = "claude_hook_next_turn"
		claudeReadiness.Detail = "`~/.claude/settings.json` LAP hooks active for Claude Desktop & CLI (UserPromptSubmit/PreToolUse injection + Stop busy-turn continuation)" + binNote + "; idle sessions cannot be woken externally without `agent_send(mode='turn')` or `agents adopt --desktop`."
	case claudeBin != "" && claudeAuth.Checked && !claudeAuth.LoggedIn:
		claudeReadiness.Status = "not_configured"
		claudeReadiness.WakeupCapability = "none"
		claudeReadiness.Detail = "Claude binary found" + binNote + ", but LAP hooks are not installed in `~/.claude/settings.json` and standalone CLI auth is logged out."
		claudeReadiness.NextAction = "Run `agents setup --claude` for Desktop & CLI hook delivery (and `claude auth login` for headless `claude -p` turns)."
	case claudeBin != "":
		claudeReadiness.Status = "not_configured"
		claudeReadiness.WakeupCapability = "none"
		claudeReadiness.Detail = "`claude` CLI installed" + binNote + " (`agent_send(mode='turn')` works), but LAP hooks are not installed in `~/.claude/settings.json`."
		claudeReadiness.NextAction = "Run `agents setup --claude` to install zero-UI hook injection and Stop continuation."
	default:
		claudeReadiness.Status = "missing_cli"
		claudeReadiness.WakeupCapability = "none"
		claudeReadiness.Detail = "`claude` CLI not found on PATH or in Claude Desktop bundled runtime."
	}
	surfaces = append(surfaces, claudeReadiness)

	// 7. OpenCode & Gemini CLI (ACP).
	if ocBin, err := exec.LookPath("opencode"); err == nil {
		surfaces = append(surfaces, SurfaceReadiness{
			ID:               "opencode",
			Driver:           "opencode",
			Surface:          "cli",
			Status:           "ready",
			WakeupCapability: "none",
			CanSendTurn:      true,
			ConfigPath:       ocBin,
			Detail:           "Supports `opencode run -s <id>` (`agent_send(mode='turn')`) and live `.sock` push when managed via `agents spawn --driver opencode --bg`.",
		})
	}
	if gemBin, err := exec.LookPath("gemini"); err == nil {
		surfaces = append(surfaces, SurfaceReadiness{
			ID:               "gemini-cli",
			Driver:           "gemini-cli",
			Surface:          "cli",
			Status:           "ready",
			WakeupCapability: "none",
			CanSendTurn:      false,
			ConfigPath:       gemBin,
			Detail:           "Supports live `.sock` push when managed via `agents spawn --driver gemini-cli --bg` (ACP); observed sessions use durable mailbox.",
		})
	}

	return DeliveryReadinessReport{
		Platform: PlatformReadiness{
			OS:                  goruntime.GOOS,
			Arch:                goruntime.GOARCH,
			PeerSocketTransport: transport,
			RuntimeDir:          rtDir,
			RuntimeDirWritable:  rtWritable,
		},
		Surfaces: surfaces,
	}
}
