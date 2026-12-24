package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strconv"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	lapruntime "github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/skill"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"gopkg.in/yaml.v3"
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

func claudeAppSupportDir() string {
	if v := strings.TrimSpace(os.Getenv("LAP_CLAUDE_APP_SUPPORT")); v != "" {
		return filepath.Clean(v)
	}
	if v := strings.TrimSpace(os.Getenv("LAP_CLAUDE_APPSUPPORT")); v != "" {
		return filepath.Clean(v)
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ""
	}
	switch goruntime.GOOS {
	case "darwin":
		return filepath.Join(home, "Library", "Application Support", "Claude")
	case "windows":
		if appData := strings.TrimSpace(os.Getenv("APPDATA")); appData != "" {
			return filepath.Join(appData, "Claude")
		}
		return filepath.Join(home, "AppData", "Roaming", "Claude")
	default:
		return filepath.Join(home, ".config", "Claude")
	}
}

func claudeUserMCPConfigPath() string {
	if v := strings.TrimSpace(os.Getenv("LAP_CLAUDE_MCP_CONFIG")); v != "" {
		return filepath.Clean(v)
	}
	if strings.TrimSpace(os.Getenv("LAP_CLAUDE_HOME")) != "" || strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")) != "" {
		dir := claudeConfigDir()
		if dir != "" {
			return filepath.Join(dir, ".claude.json")
		}
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ""
	}
	return filepath.Join(home, ".claude.json")
}

func claudeDesktopMCPConfigPath() string {
	dir := claudeAppSupportDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "claude_desktop_config.json")
}

func hasClaudeDesktopPresent() bool {
	if dir := claudeAppSupportDir(); dir != "" {
		for _, sub := range []string{"claude-code-sessions", "local-agent-mode-sessions", "claude-code", "claude_desktop_config.json"} {
			if _, err := os.Stat(filepath.Join(dir, sub)); err == nil {
				return true
			}
		}
	}
	if goruntime.GOOS == "darwin" && os.Getenv("LAP_CLAUDE_SKIP_APP_BUNDLE") != "1" && strings.TrimSpace(os.Getenv("LAP_HOME")) == "" {
		if _, err := os.Stat("/Applications/Claude.app"); err == nil {
			return true
		}
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			if _, err := os.Stat(filepath.Join(home, "Applications", "Claude.app")); err == nil {
				return true
			}
		}
	}
	return false
}

func isMCPServerRegisteredJSON(configPath, serverName string) bool {
	if strings.TrimSpace(configPath) == "" {
		return false
	}
	data, err := os.ReadFile(configPath)
	if err != nil {
		return false
	}
	var root map[string]any
	if json.Unmarshal(data, &root) != nil {
		return false
	}
	servers, _ := root["mcpServers"].(map[string]any)
	_, ok := servers[serverName]
	return ok
}

func mergeMCPServerJSON(configPath, serverName, exe string) error {
	if strings.TrimSpace(configPath) == "" {
		return fmt.Errorf("cannot resolve MCP config path for %s", serverName)
	}
	if err := os.MkdirAll(filepath.Dir(configPath), 0o755); err != nil {
		return err
	}
	root := map[string]any{}
	if data, err := os.ReadFile(configPath); err == nil && len(strings.TrimSpace(string(data))) > 0 {
		if err := json.Unmarshal(data, &root); err != nil {
			return fmt.Errorf("parse existing %s: %w", configPath, err)
		}
	}
	servers, _ := root["mcpServers"].(map[string]any)
	if servers == nil {
		servers = map[string]any{}
	}
	servers[serverName] = map[string]any{
		"command": exe,
		"args":    []string{"mcp"},
	}
	root["mcpServers"] = servers
	encoded, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	return os.WriteFile(configPath, encoded, 0o644)
}

func codexConfigDir() string {
	if v := strings.TrimSpace(os.Getenv("CODEX_HOME")); v != "" {
		return filepath.Clean(v)
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ""
	}
	return filepath.Join(home, ".codex")
}

func codexConfigTOMLPath() string {
	dir := codexConfigDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "config.toml")
}

func isCodexMCPRegistered(configPath string) bool {
	if strings.TrimSpace(configPath) == "" {
		return false
	}
	data, err := os.ReadFile(configPath)
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "[mcp_servers.lap]" || trimmed == `[mcp_servers."lap"]` || trimmed == "[mcp_servers.'lap']" {
			return true
		}
	}
	return false
}

// mergeCodexMCPConfigTOML idempotently inserts or updates [mcp_servers.lap] in ~/.codex/config.toml
// while preserving all other TOML tables, keys, and comments verbatim.
func mergeCodexMCPConfigTOML(configPath, exe string) error {
	if strings.TrimSpace(configPath) == "" {
		return fmt.Errorf("cannot resolve Codex config.toml path")
	}
	if err := os.MkdirAll(filepath.Dir(configPath), 0o755); err != nil {
		return err
	}
	block := fmt.Sprintf("[mcp_servers.lap]\ncommand = %s\nargs = [\"mcp\"]\n", strconv.Quote(exe))

	rawBytes, err := os.ReadFile(configPath)
	if err != nil {
		if !os.IsNotExist(err) {
			return err
		}
		return os.WriteFile(configPath, []byte(block), 0o600)
	}

	content := string(rawBytes)
	lines := strings.Split(content, "\n")
	out := make([]string, 0, len(lines)+4)
	inLapSection := false
	replaced := false
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		isHeader := strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]")
		if isHeader {
			if trimmed == "[mcp_servers.lap]" || trimmed == `[mcp_servers."lap"]` || trimmed == "[mcp_servers.'lap']" {
				inLapSection = true
				if !replaced {
					out = append(out, strings.TrimSuffix(block, "\n"))
					replaced = true
				}
				continue
			}
			if inLapSection {
				inLapSection = false
			}
		}
		if inLapSection {
			continue
		}
		out = append(out, line)
	}
	if !replaced {
		joined := strings.TrimRight(strings.Join(out, "\n"), "\n")
		if joined != "" {
			joined += "\n\n"
		}
		joined += block
		return os.WriteFile(configPath, []byte(joined), 0o600)
	}
	final := strings.Join(out, "\n")
	if !strings.HasSuffix(final, "\n") {
		final += "\n"
	}
	return os.WriteFile(configPath, []byte(final), 0o600)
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

	upsertEvent("SessionStart", "")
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

	// 3. Refresh Claude Code hooks & MCP configs only if already present.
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
	claudeUserMCP := claudeUserMCPConfigPath()
	if claudeUserMCP != "" && isMCPServerRegisteredJSON(claudeUserMCP, "lap") {
		applied := false
		var note string
		if !dryRun {
			if err := mergeMCPServerJSON(claudeUserMCP, "lap", exe); err != nil {
				note = err.Error()
			} else {
				applied = true
			}
		}
		actions = append(actions, map[string]any{"target": "claude-mcp", "path": claudeUserMCP, "applied": applied, "note": note})
	}
	isolatedLAPHome := strings.TrimSpace(os.Getenv("LAP_HOME")) != ""
	claudeDesktopEnvSet := strings.TrimSpace(os.Getenv("LAP_CLAUDE_APP_SUPPORT")) != "" || strings.TrimSpace(os.Getenv("LAP_CLAUDE_APPSUPPORT")) != ""
	if !isolatedLAPHome || claudeDesktopEnvSet {
		claudeDesktopMCP := claudeDesktopMCPConfigPath()
		if claudeDesktopMCP != "" && isMCPServerRegisteredJSON(claudeDesktopMCP, "lap") {
			applied := false
			var note string
			if !dryRun {
				if err := mergeMCPServerJSON(claudeDesktopMCP, "lap", exe); err != nil {
					note = err.Error()
				} else {
					applied = true
				}
			}
			actions = append(actions, map[string]any{"target": "claude-desktop-mcp", "path": claudeDesktopMCP, "applied": applied, "note": note})
		}
	}

	// 4. Refresh Codex config.toml [mcp_servers.lap] only if already present (respecting LAP_HOME isolation).
	if !isolatedLAPHome || strings.TrimSpace(os.Getenv("CODEX_HOME")) != "" {
		codexTOML := codexConfigTOMLPath()
		if codexTOML != "" && isCodexMCPRegistered(codexTOML) {
			applied := false
			var note string
			if !dryRun {
				if err := mergeCodexMCPConfigTOML(codexTOML, exe); err != nil {
					note = err.Error()
				} else {
					applied = true
				}
			}
			actions = append(actions, map[string]any{"target": "codex-mcp", "path": codexTOML, "applied": applied, "note": note})
		}
	}

	// 5. Refresh DeepSeek Harness cordis.patch.yml mcp-server-lap only if already present (respecting LAP_HOME isolation).
	if !isolatedLAPHome || strings.TrimSpace(os.Getenv("LAP_DSH_HOME")) != "" || strings.TrimSpace(os.Getenv("DSH_HOME")) != "" {
		for _, target := range deepSeekHarnessProfilePatchTargets() {
			if isDeepSeekHarnessMCPRegistered(target.path) {
				applied := false
				var note string
				if !dryRun {
					if err := mergeDeepSeekHarnessMCPConfigYAML(target.path, exe); err != nil {
						note = err.Error()
					} else {
						applied = true
					}
				}
				actions = append(actions, map[string]any{"target": target.targetName, "path": target.path, "applied": applied, "note": note})
			}
		}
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

	// 2. OpenAI Codex (CLI & ChatGPT / Codex Desktop).
	codexBin, codexBinSource := lapruntime.ResolveCodexBinaryDetail()
	codexTOML := codexConfigTOMLPath()
	codexMCPOK := isCodexMCPRegistered(codexTOML)
	if codexBin != "" {
		sourceNote := ""
		switch codexBinSource {
		case "chatgpt_bundle":
			sourceNote = fmt.Sprintf(" (discovered ChatGPT.app bundled binary at %s)", codexBin)
		case "desktop_bundle":
			sourceNote = fmt.Sprintf(" (discovered Codex Desktop bundled binary at %s)", codexBin)
		case "codex_package":
			sourceNote = fmt.Sprintf(" (discovered Codex managed package binary at %s)", codexBin)
		case "local_bin":
			sourceNote = fmt.Sprintf(" (discovered ~/.local/bin binary at %s)", codexBin)
		}
		mcpNote := "; `lap` MCP server registered in `~/.codex/config.toml`"
		nextAction := ""
		if !codexMCPOK {
			mcpNote = "; `lap` MCP server not yet registered in `~/.codex/config.toml`"
			nextAction = "Run `agents setup --codex` to register the `lap` MCP server in Codex (CLI & ChatGPT/Codex Desktop)."
		}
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
			Detail:              "Active Codex turns use `turn/steer` on the owning app-server. Idle threads fall back to `codex queue --resume`" + sourceNote + mcpNote + ".",
			NextAction:          nextAction,
		})
	} else if codexMCPOK {
		surfaces = append(surfaces, SurfaceReadiness{
			ID:                  "codex",
			Driver:              "codex",
			Surface:             "cli+desktop",
			Status:              "not_configured",
			WakeupCapability:    "none",
			CanWakeFromIdle:     false,
			CanSendTurn:         false,
			BusyTurnAutoDeliver: false,
			ConfigPath:          codexTOML,
			Detail:              "`lap` MCP server is registered in `~/.codex/config.toml`, but no `codex` binary was found on PATH or in ChatGPT/Codex app bundles.",
			NextAction:          "Install Codex CLI or ChatGPT/Codex Desktop to enable `codex queue --resume` wakeup and managed turns.",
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
			Detail:              "`codex` CLI not found on PATH or in ChatGPT/Codex app bundles; observed Codex messages fall back to durable SQLite mailbox.",
			NextAction:          "Install Codex CLI (or ChatGPT/Codex Desktop) and run `agents setup --codex`.",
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
	claudeMCPOK := isMCPServerRegisteredJSON(claudeUserMCPConfigPath(), "lap")
	claudeDesktopMCPOK := isMCPServerRegisteredJSON(claudeDesktopMCPConfigPath(), "lap")
	claudeDesktopPresent := hasClaudeDesktopPresent()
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
	mcpSummary := ""
	switch {
	case claudeMCPOK && claudeDesktopMCPOK:
		mcpSummary = "; `lap` MCP registered in `~/.claude.json` & `claude_desktop_config.json`"
	case claudeMCPOK:
		mcpSummary = "; `lap` MCP registered in `~/.claude.json`"
	case claudeDesktopMCPOK:
		mcpSummary = "; `lap` MCP registered in `claude_desktop_config.json`"
	default:
		mcpSummary = "; `lap` MCP not yet registered"
	}
	claudeCrossPolicy := lapruntime.ClaudeCrossSessionInboundPolicy()
	switch {
	case claudeBin != "" && claudeCrossPolicy == "accept":
		claudeReadiness.Status = "ready_live_push"
		claudeReadiness.WakeupCapability = "claude_peer_push"
		claudeReadiness.CanWakeFromIdle = true
		claudeReadiness.Detail = "Live Claude peer wakeup active via official `claude mcp serve` (`SendMessage`) with `crossSessionInbound=\"accept\"` in `~/.claude/settings.json`" + binNote + mcpSummary
		if claudeHooksOK {
			claudeReadiness.Detail += "; LAP hooks (`SessionStart`/`UserPromptSubmit`/`PreToolUse`/`Stop`) also active."
		} else {
			claudeReadiness.Detail += "; LAP fallback hooks not yet installed."
		}
		if !claudeHooksOK || !claudeMCPOK || (claudeDesktopPresent && !claudeDesktopMCPOK) {
			claudeReadiness.NextAction = "Run `agents setup --claude` to finish wiring hooks and `lap` MCP across `~/.claude.json` and `claude_desktop_config.json`."
		}
	case claudeHooksOK && claudeBin != "" && claudeAuth.Checked && !claudeAuth.LoggedIn:
		claudeReadiness.Status = "hooks_only"
		claudeReadiness.WakeupCapability = "claude_hook_next_turn"
		claudeReadiness.Detail = "`~/.claude/settings.json` LAP hooks active for Claude Desktop & CLI (SessionStart/UserPromptSubmit/PreToolUse injection + Stop busy-turn continuation)" + binNote + mcpSummary + "; standalone headless `claude -p` CLI auth is logged out (Desktop tabs use Desktop-injected session auth). Set `\"crossSessionInbound\": \"accept\"` in `~/.claude/settings.json` to enable zero-approval idle wakeup via `claude mcp serve` (`claude_peer_push`)."
		if !claudeMCPOK || (claudeDesktopPresent && !claudeDesktopMCPOK) {
			claudeReadiness.NextAction = "Run `agents setup --claude` to register `lap` MCP (and optionally set `\"crossSessionInbound\": \"accept\"` in `~/.claude/settings.json` for live idle wakeup)."
		} else {
			claudeReadiness.NextAction = "Claude Desktop Code Tab is ready via hooks + MCP; set `\"crossSessionInbound\": \"accept\"` in `~/.claude/settings.json` for zero-approval idle wakeup via `claude mcp serve`."
		}
	case claudeHooksOK:
		claudeReadiness.Status = "hooks_only"
		claudeReadiness.WakeupCapability = "claude_hook_next_turn"
		claudeReadiness.Detail = "`~/.claude/settings.json` LAP hooks active for Claude Desktop & CLI (SessionStart/UserPromptSubmit/PreToolUse injection + Stop busy-turn continuation)" + binNote + mcpSummary + "; set `\"crossSessionInbound\": \"accept\"` in `~/.claude/settings.json` to enable zero-approval idle wakeup via `claude mcp serve` (`claude_peer_push`), or use `agent_send(mode='turn')`."
		if !claudeMCPOK || (claudeDesktopPresent && !claudeDesktopMCPOK) {
			claudeReadiness.NextAction = "Run `agents setup --claude` to register the `lap` MCP server (and optionally set `\"crossSessionInbound\": \"accept\"` in `~/.claude/settings.json` for live idle wakeup)."
		} else {
			claudeReadiness.NextAction = "Set `\"crossSessionInbound\": \"accept\"` in `~/.claude/settings.json` to enable zero-approval idle wakeup via `claude mcp serve` (`claude_peer_push`)."
		}
	case claudeBin != "" && claudeAuth.Checked && !claudeAuth.LoggedIn:
		claudeReadiness.Status = "not_configured"
		claudeReadiness.WakeupCapability = "none"
		claudeReadiness.Detail = "Claude binary found" + binNote + mcpSummary + ", but LAP hooks are not installed in `~/.claude/settings.json` and standalone CLI auth is logged out."
		claudeReadiness.NextAction = "Run `agents setup --claude` for Desktop & CLI hook + MCP delivery (and optionally `claude auth login` for headless `claude -p` turns)."
	case claudeBin != "":
		claudeReadiness.Status = "not_configured"
		claudeReadiness.WakeupCapability = "none"
		claudeReadiness.Detail = "`claude` CLI installed" + binNote + mcpSummary + " (`agent_send(mode='turn')` works), but LAP hooks are not installed in `~/.claude/settings.json`."
		claudeReadiness.NextAction = "Run `agents setup --claude` to install zero-UI hook injection and Stop continuation."
	case claudeDesktopPresent:
		claudeReadiness.Status = "not_configured"
		claudeReadiness.WakeupCapability = "none"
		claudeReadiness.Detail = "Claude Desktop detected" + mcpSummary + ", but LAP hooks are not installed in `~/.claude/settings.json` and bundled `claude` CLI was not found yet (open Code tab once in Claude.app)."
		claudeReadiness.NextAction = "Run `agents setup --claude` to configure hooks & MCP for Claude Desktop."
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

	// 8. Grok Bot (Desktop App — Observed client replica + local-exec-daemon CLI).
	if grokSurf, ok := collectGrokBotReadiness(); ok {
		surfaces = append(surfaces, grokSurf)
	}

	// 9. DeepSeek Harness (`dsh` CLI / Desktop / Web / ACP).
	if dshSurf, ok := collectDeepSeekHarnessReadiness(); ok {
		surfaces = append(surfaces, dshSurf)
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

func collectGrokBotReadiness() (SurfaceReadiness, bool) {
	appSupport := indexer.GrokBotAppSupport()
	grokHome := indexer.GrokBotHome()

	detected := false
	configPath := ""
	var notes []string

	if appSupport != "" {
		persistDir := filepath.Join(appSupport, "sand-client-persistence")
		if fi, err := os.Stat(persistDir); err == nil && fi.IsDir() {
			detected = true
			configPath = persistDir
		}
		if data, err := os.ReadFile(filepath.Join(appSupport, "desktop-status.json")); err == nil && len(data) > 0 {
			detected = true
			var st struct {
				PID        int    `json:"pid"`
				AppVersion string `json:"appVersion"`
			}
			if json.Unmarshal(data, &st) == nil {
				if st.AppVersion != "" {
					notes = append(notes, "Grok Bot "+st.AppVersion)
				}
				if st.PID > 0 && store.IsPIDAlive(st.PID) {
					notes = append(notes, "desktop app running")
				}
			}
		}
	}

	localExecRunning := false
	if grokHome != "" {
		if data, err := os.ReadFile(filepath.Join(grokHome, "local-exec-daemon.json")); err == nil && len(data) > 0 {
			detected = true
			var dm struct {
				PID int `json:"pid"`
			}
			if json.Unmarshal(data, &dm) == nil && dm.PID > 0 && store.IsPIDAlive(dm.PID) {
				localExecRunning = true
				notes = append(notes, "local-exec-daemon running")
			}
		}
		if data, err := os.ReadFile(filepath.Join(grokHome, "settings.json")); err == nil && len(data) > 0 {
			var cfg struct {
				LocalToolPermission string `json:"localToolPermission"`
			}
			if json.Unmarshal(data, &cfg) == nil && strings.TrimSpace(cfg.LocalToolPermission) != "" {
				notes = append(notes, "localToolPermission="+strings.TrimSpace(cfg.LocalToolPermission))
			}
		}
	}

	if !detected && goruntime.GOOS == "darwin" && os.Getenv("LAP_GROKBOT_SKIP_APP_BUNDLE") != "1" && strings.TrimSpace(os.Getenv("LAP_HOME")) == "" {
		if _, err := os.Stat("/Applications/Grok Bot.app"); err == nil {
			detected = true
			configPath = "/Applications/Grok Bot.app"
		}
	}
	if !detected {
		return SurfaceReadiness{}, false
	}

	prefix := ""
	if len(notes) > 0 {
		prefix = strings.Join(notes, ", ") + "; "
	}
	detail := prefix + "observed-only read-only client-replica indexing (`sand-client-persistence`); Grok Bot cloud/Box MCP does not spawn host stdio `agents mcp`, but Grok Bot agents can invoke `agents` CLI via local-exec-daemon."
	nextAction := ""
	if !localExecRunning {
		nextAction = "Enable local execution in Grok Bot so its agents can invoke `agents` CLI on this host."
	}
	return SurfaceReadiness{
		ID:                  "grok-bot",
		Driver:              "grok-bot",
		Surface:             "desktop",
		Status:              "ready",
		WakeupCapability:    "none",
		CanWakeFromIdle:     false,
		CanSendTurn:         false,
		BusyTurnAutoDeliver: false,
		ConfigPath:          configPath,
		Detail:              detail,
		NextAction:          nextAction,
	}, true
}

type dshPatchTarget struct {
	profile    string
	targetName string
	path       string
}

func deepSeekHarnessConfigDir() string {
	if v := strings.TrimSpace(os.Getenv("LAP_DSH_HOME")); v != "" {
		return filepath.Clean(v)
	}
	if v := strings.TrimSpace(os.Getenv("DSH_HOME")); v != "" {
		return filepath.Clean(v)
	}
	if strings.TrimSpace(os.Getenv("LAP_HOME")) != "" {
		return ""
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ""
	}
	return filepath.Join(home, ".dsh")
}

func deepSeekHarnessProfilePatchTargets() []dshPatchTarget {
	dir := deepSeekHarnessConfigDir()
	if dir == "" {
		return nil
	}
	profilesDir := filepath.Join(dir, "profiles")
	var out []dshPatchTarget
	for _, prof := range []string{"desktop", "web"} {
		profPath := filepath.Join(profilesDir, prof)
		if fi, err := os.Stat(profPath); err == nil && fi.IsDir() {
			out = append(out, dshPatchTarget{
				profile:    prof,
				targetName: "deepseek-harness-" + prof + "-mcp",
				path:       filepath.Join(profPath, "cordis.patch.yml"),
			})
		}
	}
	return out
}

func isDeepSeekHarnessMCPRegistered(patchPath string) bool {
	if strings.TrimSpace(patchPath) == "" {
		return false
	}
	data, err := os.ReadFile(patchPath)
	if err != nil || len(data) == 0 {
		return false
	}
	var doc yaml.Node
	if yaml.Unmarshal(data, &doc) != nil || len(doc.Content) == 0 {
		return false
	}
	root := doc.Content[0]
	if root.Kind != yaml.SequenceNode {
		return false
	}
	return findDeepSeekLapServerNode(root) != nil
}

func yamlMapGet(m *yaml.Node, key string) *yaml.Node {
	if m == nil || m.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

func yamlMapSet(m *yaml.Node, key string, val *yaml.Node) {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			m.Content[i+1] = val
			return
		}
	}
	m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, val)
}

func findDeepSeekLapServerNode(seq *yaml.Node) *yaml.Node {
	if seq == nil || seq.Kind != yaml.SequenceNode {
		return nil
	}
	isLapRow := func(item *yaml.Node) bool {
		if item == nil || item.Kind != yaml.MappingNode {
			return false
		}
		if idNode := yamlMapGet(item, "id"); idNode != nil && idNode.Value == "mcp-server-lap" {
			return true
		}
		if nameNode := yamlMapGet(item, "name"); nameNode != nil && nameNode.Value == "@deepseek-ai/dsh-mcp-manager/server" {
			if cfg := yamlMapGet(item, "config"); cfg != nil {
				if sn := yamlMapGet(cfg, "serverName"); sn != nil && sn.Value == "lap" {
					return true
				}
			}
		}
		return false
	}
	for _, entry := range seq.Content {
		if isLapRow(entry) {
			return entry
		}
		if ins := yamlMapGet(entry, "insert"); ins != nil && ins.Kind == yaml.SequenceNode {
			for _, sub := range ins.Content {
				if isLapRow(sub) {
					return sub
				}
			}
		}
	}
	return nil
}

func buildDeepSeekLapServerRowNode(exe string) *yaml.Node {
	argsSeq := &yaml.Node{
		Kind: yaml.SequenceNode,
		Tag:  "!!seq",
		Content: []*yaml.Node{
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "mcp"},
		},
	}
	cfgMap := &yaml.Node{
		Kind: yaml.MappingNode,
		Tag:  "!!map",
		Content: []*yaml.Node{
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "serverName"},
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "lap"},
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "transport"},
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "stdio"},
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "command"},
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: exe},
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "args"},
			argsSeq,
		},
	}
	return &yaml.Node{
		Kind: yaml.MappingNode,
		Tag:  "!!map",
		Content: []*yaml.Node{
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "id"},
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "mcp-server-lap"},
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "name"},
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "@deepseek-ai/dsh-mcp-manager/server"},
			{Kind: yaml.ScalarNode, Tag: "!!str", Value: "config"},
			cfgMap,
		},
	}
}

// mergeDeepSeekHarnessMCPConfigYAML idempotently registers `@deepseek-ai/dsh-mcp-manager/server`
// (`serverName: lap`) inside a DeepSeek Harness profile `cordis.patch.yml`, preserving existing
// YAML entries, comments, and custom tags (`!!js`).
func mergeDeepSeekHarnessMCPConfigYAML(patchPath, exe string) error {
	if strings.TrimSpace(patchPath) == "" {
		return fmt.Errorf("cannot resolve DeepSeek Harness cordis.patch.yml path")
	}
	if err := os.MkdirAll(filepath.Dir(patchPath), 0o755); err != nil {
		return err
	}

	var doc yaml.Node
	if data, err := os.ReadFile(patchPath); err == nil && len(strings.TrimSpace(string(data))) > 0 {
		if err := yaml.Unmarshal(data, &doc); err != nil {
			return fmt.Errorf("parse existing %s: %w", patchPath, err)
		}
	}

	var seq *yaml.Node
	if len(doc.Content) == 0 {
		seq = &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
		doc = yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{seq}}
	} else if doc.Content[0].Kind == yaml.SequenceNode {
		seq = doc.Content[0]
		seq.Style = 0
	} else {
		return fmt.Errorf("expected top-level YAML array in %s", patchPath)
	}

	rowNode := buildDeepSeekLapServerRowNode(exe)
	if existing := findDeepSeekLapServerNode(seq); existing != nil {
		existing.Content = rowNode.Content
	} else {
		insertEntry := &yaml.Node{
			Kind: yaml.MappingNode,
			Tag:  "!!map",
			Content: []*yaml.Node{
				{Kind: yaml.ScalarNode, Tag: "!!str", Value: "insert"},
				{Kind: yaml.SequenceNode, Tag: "!!seq", Content: []*yaml.Node{rowNode}},
			},
		}
		seq.Content = append(seq.Content, insertEntry)
	}

	var buf strings.Builder
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		_ = enc.Close()
		return err
	}
	if err := enc.Close(); err != nil {
		return err
	}
	return os.WriteFile(patchPath, []byte(buf.String()), 0o644)
}

func collectDeepSeekHarnessReadiness() (SurfaceReadiness, bool) {
	dshBin, dshSource := lapruntime.ResolveDeepSeekHarnessBinaryDetail()
	dshHome := deepSeekHarnessConfigDir()

	hasSessions := dshHome != "" && func() bool {
		fi, err := os.Stat(filepath.Join(dshHome, "sessions"))
		return err == nil && fi.IsDir()
	}()
	targets := deepSeekHarnessProfilePatchTargets()
	hasDesktopApp := false
	if goruntime.GOOS == "darwin" && os.Getenv("LAP_DSH_SKIP_APP_BUNDLE") != "1" && strings.TrimSpace(os.Getenv("LAP_HOME")) == "" {
		if _, err := os.Stat("/Applications/DeepSeek Harness.app"); err == nil {
			hasDesktopApp = true
		}
	}

	if dshBin == "" && !hasSessions && len(targets) == 0 && !hasDesktopApp {
		return SurfaceReadiness{}, false
	}

	registeredProfiles := []string{}
	for _, t := range targets {
		if isDeepSeekHarnessMCPRegistered(t.path) {
			registeredProfiles = append(registeredProfiles, t.profile)
		}
	}

	configPath := dshBin
	if configPath == "" && dshHome != "" {
		configPath = dshHome
	}

	var notes []string
	if dshSource != "" && dshSource != "path" {
		notes = append(notes, fmt.Sprintf("discovered %s binary at %s", dshSource, dshBin))
	}
	if len(registeredProfiles) > 0 {
		notes = append(notes, fmt.Sprintf("`lap` MCP registered in %s profile(s)", strings.Join(registeredProfiles, "+")))
	} else if len(targets) > 0 {
		notes = append(notes, "`lap` MCP not yet registered in `cordis.patch.yml`")
	}

	status := "ready"
	canSendTurn := dshBin != ""
	nextAction := ""
	if dshBin == "" {
		status = "missing_cli"
		nextAction = "Install DeepSeek Harness CLI (`dsh`) to enable headless `--session-id` turns and managed PeerHost sessions."
	} else if len(targets) > 0 && len(registeredProfiles) == 0 {
		nextAction = "Run `agents setup --deepseek-harness` to register the `lap` MCP server in DeepSeek Harness profile `cordis.patch.yml`."
	}

	detail := "Supports headless `dsh --profile headless --json --session-id <id>` (`agent_send(mode='turn')`), live `.sock` push when managed via `agents spawn --driver deepseek-harness --bg`, and read-only `.jsonl.zstd` + `session.lock` indexing"
	if len(notes) > 0 {
		detail += " (" + strings.Join(notes, "; ") + ")"
	}
	detail += "."

	surface := "cli"
	if hasDesktopApp || len(targets) > 0 {
		surface = "cli+desktop"
	}

	return SurfaceReadiness{
		ID:                  "deepseek-harness",
		Driver:              "deepseek-harness",
		Surface:             surface,
		Status:              status,
		WakeupCapability:    "none",
		CanWakeFromIdle:     false,
		CanSendTurn:         canSendTurn,
		BusyTurnAutoDeliver: false,
		ConfigPath:          configPath,
		Detail:              detail,
		NextAction:          nextAction,
	}, true
}
