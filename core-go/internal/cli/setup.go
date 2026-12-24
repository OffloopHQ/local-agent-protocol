package cli

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"charm.land/huh/v2"
	"github.com/spf13/cobra"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/buildinfo"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/driver"
	mcpserver "github.com/OffloopHQ/local-agent-protocol/core-go/internal/mcp"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	lapruntime "github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/skill"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/substrate"
	"github.com/OffloopHQ/local-agent-protocol/spec"
)

func newDoctorCmd() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "doctor",
		Short: "Diagnose installed harnesses, terminal substrates, and LAP state health",
		RunE: func(cmd *cobra.Command, _ []string) error {
			home, err := paths.HomeDir()
			if err != nil {
				return err
			}
			dbPath, err := paths.StateDBPath()
			if err != nil {
				return err
			}
			_, dbErr := os.Stat(dbPath)
			sub := substrate.Detect()
			drivers := driver.DefaultProbes(cmd.Context())
			exePath, _ := os.Executable()
			mcpProcs, staleProcs := detectRunningMCPProcesses(exePath)
			readiness := collectDeliveryReadiness(cmd.Context())
			report := map[string]any{
				"cliVersion":        buildinfo.Version(),
				"commit":            buildinfo.Commit(),
				"protocolVersion":   spec.ProtocolVersion,
				"lapHome":           home,
				"runtimeDir":        paths.RuntimeDir(),
				"stateDbExists":     dbErr == nil,
				"substrate":         sub,
				"drivers":           drivers,
				"deliveryReadiness": readiness,
				"mcpProcesses":      mcpProcs,
				"staleMcpProcesses": staleProcs,
			}
			if len(staleProcs) > 0 {
				report["staleMcpHint"] = fmt.Sprintf("%d long-lived `agents mcp` stdio process(es) were started before the currently installed binary was built/upgraded. Reload the `lap` MCP server in the host app (or restart the host thread) to pick up the hot-reloading server; durable SQLite watch_subscriptions are preserved across reloads.", len(staleProcs))
			}
			if wantsJSON(cmd, asJSON) {
				return printJSON(report)
			}

			ui := newTerminalUI(os.Stdout)
			ui.line(ui.style(ui.title, fmt.Sprintf("agents %s", buildinfo.Summary(spec.ProtocolVersion))))
			ui.linef("%s %s (state.db exists: %s)", ui.style(ui.label, "LAP Home   :"), home, ui.statusBadge(fmt.Sprintf("%v", dbErr == nil)))
			ui.linef("%s %s", ui.style(ui.label, "Runtime Dir:"), paths.RuntimeDir())
			ui.linef("%s active=%s available=%v", ui.style(ui.label, "Substrate  :"), sub.Active, sub.Available)
			if len(staleProcs) > 0 {
				ui.linef("%s %d stale `agents mcp` process(es) predating installed binary (reload host MCP to upgrade; active subscriptions stay intact)", ui.style(ui.warn, "MCP Reload :"), len(staleProcs))
			}
			ui.line("")

			rows := make([][]string, 0, len(drivers))
			for _, d := range drivers {
				ver := ui.statusBadge("missing")
				if d.Installed {
					v := d.Version
					if v == "" {
						v = "installed"
					}
					ver = ui.style(ui.ok, v)
				}
				rows = append(rows, []string{d.ID, ver, d.Steering, d.OutputSchema})
			}
			ui.renderTable([]string{"DRIVER", "STATUS", "STEERING", "OUTPUT SCHEMA"}, rows)
			ui.line("")
			ui.line(ui.style(ui.title, fmt.Sprintf("Delivery & Wakeup Readiness (%s/%s, transport=%s)", readiness.Platform.OS, readiness.Platform.Arch, readiness.Platform.PeerSocketTransport)))
			rRows := make([][]string, 0, len(readiness.Surfaces))
			for _, s := range readiness.Surfaces {
				rRows = append(rRows, []string{
					s.ID,
					ui.statusBadge(s.Status),
					s.WakeupCapability,
					fmt.Sprintf("idle=%t busy=%t turn=%t", s.CanWakeFromIdle, s.BusyTurnAutoDeliver, s.CanSendTurn),
				})
			}
			ui.renderTable([]string{"SURFACE", "READINESS", "WAKEUP", "CAPABILITIES"}, rRows)
			for _, s := range readiness.Surfaces {
				if s.NextAction != "" {
					ui.linef("%s [%s] %s", ui.style(ui.warn, "Next ->"), s.ID, s.NextAction)
				}
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newInitCmd() *cobra.Command {
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Initialize ~/.agents/lap/state.db (lazy) and install the version-synced Skill stub",
		RunE: func(cmd *cobra.Command, _ []string) error {
			dbPath, err := paths.StateDBPath()
			if err != nil {
				return err
			}
			skillPath, err := paths.SkillStubPath()
			if err != nil {
				return err
			}
			ui := newTerminalUI(os.Stdout)
			if dryRun {
				ui.linef("[dry-run] would initialize SQLite WAL store at %s", dbPath)
				ui.linef("[dry-run] would write Skill stub at %s", skillPath)
				return nil
			}
			st, err := store.Open(cmd.Context(), dbPath)
			if err != nil {
				return err
			}
			if err := st.Close(); err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Dir(skillPath), 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(skillPath, []byte(skill.StubMarkdown()), 0o644); err != nil {
				return err
			}
			ui.linef("%s Initialized LAP state at %s", ui.style(ui.ok, "✓"), dbPath)
			ui.linef("%s Installed Skill stub at %s", ui.style(ui.ok, "✓"), skillPath)
			return nil
		},
	}
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Preview actions without writing files")
	return cmd
}

func claudeSkillStubPath() string {
	if v := strings.TrimSpace(os.Getenv("LAP_CLAUDE_SKILL_PATH")); v != "" {
		return v
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".claude", "skills", "agents", "SKILL.md")
}

func newSkillCmd() *cobra.Command {
	skillCmd := &cobra.Command{
		Use:   "skill",
		Short: "Print the full version-exact agent guide (playwriter/rex style), or install/remove the Skill stub",
		Run: func(_ *cobra.Command, _ []string) {
			newTerminalUI(os.Stdout).renderMarkdown(skill.FullGuide(buildinfo.Version()))
		},
	}

	var withClaude bool
	var ifPresent bool
	installCmd := &cobra.Command{
		Use:   "install",
		Short: "Install the lightweight LAP Skill stub into ~/.agents/skills/agents/SKILL.md",
		RunE: func(_ *cobra.Command, _ []string) error {
			stubPath, err := paths.SkillStubPath()
			if err != nil {
				return err
			}
			ui := newTerminalUI(os.Stdout)
			if ifPresent {
				if _, err := os.Stat(stubPath); err == nil {
					if err := os.WriteFile(stubPath, []byte(skill.StubMarkdown()), 0o644); err != nil {
						return err
					}
					ui.linef("%s Refreshed LAP Skill stub at %s", ui.style(ui.ok, "✓"), stubPath)
				}
				if cp := claudeSkillStubPath(); cp != "" {
					if _, err := os.Stat(cp); err == nil {
						if err := os.WriteFile(cp, []byte(skill.StubMarkdown()), 0o644); err != nil {
							return err
						}
						ui.linef("%s Refreshed Claude Skill stub at %s", ui.style(ui.ok, "✓"), cp)
					}
				}
				return nil
			}
			if err := paths.EnsureDir(filepath.Dir(stubPath)); err != nil {
				return err
			}
			if err := os.WriteFile(stubPath, []byte(skill.StubMarkdown()), 0o644); err != nil {
				return err
			}
			ui.linef("%s Installed LAP Skill stub at %s", ui.style(ui.ok, "✓"), stubPath)
			if withClaude {
				if cp := claudeSkillStubPath(); cp != "" {
					if err := paths.EnsureDir(filepath.Dir(cp)); err != nil {
						return err
					}
					if err := os.WriteFile(cp, []byte(skill.StubMarkdown()), 0o644); err != nil {
						return err
					}
					ui.linef("%s Installed Claude Skill stub at %s", ui.style(ui.ok, "✓"), cp)
				}
			}
			return nil
		},
	}
	installCmd.Flags().BoolVar(&withClaude, "claude", false, "Also install stub into ~/.claude/skills/agents/SKILL.md")
	installCmd.Flags().BoolVar(&ifPresent, "if-present", false, "Refresh existing ~/.agents and ~/.claude Skill stubs only if already present (silent no-op otherwise)")

	removeCmd := &cobra.Command{
		Use:   "remove",
		Short: "Remove installed LAP Skill stubs",
		RunE: func(_ *cobra.Command, _ []string) error {
			ui := newTerminalUI(os.Stdout)
			if stubPath, err := paths.SkillStubPath(); err == nil {
				_ = os.Remove(stubPath)
				ui.linef("Removed %s", stubPath)
			}
			if cp := claudeSkillStubPath(); cp != "" {
				if _, err := os.Stat(cp); err == nil {
					_ = os.Remove(cp)
					ui.linef("Removed %s", cp)
				}
			}
			return nil
		},
	}

	skillCmd.AddCommand(installCmd, removeCmd)
	return skillCmd
}

func newSetupCmd() *cobra.Command {
	var dryRun, doSkill, doClaude, doCodex, doAntigravity, doDeepSeek, doAll, ifPresent, noSkill, asJSON bool
	cmd := &cobra.Command{
		Use:   "setup",
		Short: "One-command onboarding to wire LAP CLI, Skill, Hooks, and MCP server into local coding agents",
		RunE: func(cmd *cobra.Command, _ []string) error {
			jsonMode := wantsJSON(cmd, asJSON)
			exe, err := os.Executable()
			if err != nil || strings.TrimSpace(exe) == "" {
				exe = "agents"
			}
			if ifPresent {
				actions := refreshInstalledIntegrationsWithOptions(exe, dryRun, !noSkill)
				out := map[string]any{
					"dryRun":    dryRun,
					"ifPresent": true,
					"binary":    exe,
					"actions":   actions,
				}
				if jsonMode {
					return printJSON(out)
				}
				ui := newTerminalUI(os.Stdout)
				for _, a := range actions {
					if applied, _ := a["applied"].(bool); applied {
						ui.linef("%s Refreshed %s (%s)", ui.style(ui.ok, "✓"), a["target"], a["path"])
					}
				}
				return nil
			}

			// Explicit human-input boundary (corp/intel pattern): run Charm Huh interactive
			// wizard ONLY when invoked on a TTY with no flags and non-JSON output.
			if !dryRun && !jsonMode && !doSkill && !doClaude && !doCodex && !doAntigravity && !doDeepSeek && !doAll && isInteractiveTTY() {
				selected := []string{"skill", "claude", "codex", "antigravity", "deepseek-harness"}
				form := huh.NewForm(
					huh.NewGroup(
						huh.NewMultiSelect[string]().
							Title("Select LAP integrations to configure").
							Options(
								huh.NewOption("Install ~/.agents/skills/agents/SKILL.md stub", "skill"),
								huh.NewOption("Configure Claude Code Skill + `lap` MCP server", "claude"),
								huh.NewOption("Register `lap` MCP server in OpenAI Codex (CLI & Desktop)", "codex"),
								huh.NewOption("Configure Google Antigravity Skill + `lap` MCP server", "antigravity"),
								huh.NewOption("Register `lap` MCP server in DeepSeek Harness (dsh)", "deepseek-harness"),
							).
							Value(&selected),
					),
				)
				if err := form.Run(); err != nil {
					return err
				}
				for _, s := range selected {
					switch s {
					case "skill":
						doSkill = true
					case "claude":
						doClaude = true
					case "codex":
						doCodex = true
					case "antigravity":
						doAntigravity = true
					case "deepseek-harness":
						doDeepSeek = true
					}
				}
			} else if doAll || (!doSkill && !doClaude && !doCodex && !doAntigravity && !doDeepSeek) {
				doSkill = true
				if doAll {
					doClaude = true
					doCodex = true
					doAntigravity = true
					doDeepSeek = true
				}
			}

			dbPath, err := paths.StateDBPath()
			if err != nil {
				return err
			}
			stubPath, err := paths.SkillStubPath()
			if err != nil {
				return err
			}
			claudeStub := claudeSkillStubPath()

			plan := map[string]any{
				"dryRun":    dryRun,
				"binary":    exe,
				"stateDb":   dbPath,
				"skillStub": stubPath,
				"skillsCli": "npx skills add OffloopHQ/local-agent-protocol",
				"actions":   []map[string]any{},
				"claudeHook": map[string]any{
					"PreToolUse": []map[string]any{{
						"matcher": "*",
						"hooks": []map[string]any{{
							"type":    "command",
							"command": exe + " hook-check --event PreToolUse",
						}},
					}},
				},
			}
			actions := []map[string]any{}

			if !dryRun {
				if st, err := store.Open(cmd.Context(), dbPath); err != nil {
					return err
				} else {
					_ = st.Close()
				}
			}
			actions = append(actions, map[string]any{"target": "state-db", "path": dbPath, "applied": !dryRun})

			if doSkill || doAntigravity || doDeepSeek {
				if !dryRun {
					if err := paths.EnsureDir(filepath.Dir(stubPath)); err != nil {
						return err
					}
					if err := os.WriteFile(stubPath, []byte(skill.StubMarkdown()), 0o644); err != nil {
						return err
					}
				}
				actions = append(actions, map[string]any{"target": "agents-skill", "path": stubPath, "applied": !dryRun})
			}

			if doClaude {
				if claudeStub != "" {
					if !dryRun {
						if err := paths.EnsureDir(filepath.Dir(claudeStub)); err != nil {
							return err
						}
						if err := os.WriteFile(claudeStub, []byte(skill.StubMarkdown()), 0o644); err != nil {
							return err
						}
					}
					actions = append(actions, map[string]any{"target": "claude-skill", "path": claudeStub, "applied": !dryRun})
				}
				claudeBin := lapruntime.ResolveClaudeBinary()
				claudeMCPPath := claudeUserMCPConfigPath()
				claudeMCPCmd := []string{claudeBin, "mcp", "add", "-s", "user", "lap", "--", exe, "mcp"}
				if claudeBin == "" {
					claudeMCPCmd[0] = "claude"
				}
				applied := false
				var errMsg string
				if !dryRun {
					if claudeBin != "" {
						cCmd := exec.CommandContext(cmd.Context(), claudeMCPCmd[0], claudeMCPCmd[1:]...)
						cCmd.Env = lapruntime.FilteredClaudeEnv()
						if out, runErr := cCmd.CombinedOutput(); runErr != nil {
							// Fallback to idempotent direct merge into ~/.claude.json (handles already-exists,
							// sandboxed Desktop bundles, or non-interactive auth prompts).
							if mergeErr := mergeMCPServerJSON(claudeMCPPath, "lap", exe); mergeErr != nil {
								errMsg = strings.TrimSpace(string(out)) + "; fallback merge failed: " + mergeErr.Error()
							} else {
								applied = true
							}
						} else {
							applied = true
						}
					} else {
						if mergeErr := mergeMCPServerJSON(claudeMCPPath, "lap", exe); mergeErr != nil {
							errMsg = "claude CLI not found in PATH or Claude Desktop bundle; fallback merge failed: " + mergeErr.Error()
						} else {
							applied = true
						}
					}
				}
				claudeMCPAction := map[string]any{
					"target":  "claude-mcp",
					"path":    claudeMCPPath,
					"applied": applied,
					"note":    errMsg,
				}
				if claudeBin != "" {
					claudeMCPAction["command"] = strings.Join(claudeMCPCmd, " ")
				}
				actions = append(actions, claudeMCPAction)

				// Also register `lap` in Claude Desktop's claude_desktop_config.json when Desktop App Support exists.
				claudeDesktopDir := claudeAppSupportDir()
				claudeDesktopMCP := claudeDesktopMCPConfigPath()
				if claudeDesktopDir != "" && claudeDesktopMCP != "" {
					if fi, sErr := os.Stat(claudeDesktopDir); sErr == nil && fi.IsDir() {
						desktopApplied := false
						var desktopErr string
						if !dryRun {
							if err := mergeMCPServerJSON(claudeDesktopMCP, "lap", exe); err != nil {
								desktopErr = err.Error()
							} else {
								desktopApplied = true
							}
						}
						actions = append(actions, map[string]any{
							"target":  "claude-desktop-mcp",
							"path":    claudeDesktopMCP,
							"applied": desktopApplied,
							"note":    desktopErr,
						})
					}
				}

				claudeSettingsPath := claudeSettingsConfigPath()
				claudeHooksApplied := false
				var claudeHooksErr string
				if !dryRun {
					if err := mergeClaudeHooksConfig(claudeSettingsPath, exe); err != nil {
						claudeHooksErr = err.Error()
					} else {
						claudeHooksApplied = true
					}
				}
				actions = append(actions, map[string]any{
					"target":  "claude-hooks",
					"path":    claudeSettingsPath,
					"applied": claudeHooksApplied,
					"note":    claudeHooksErr,
				})
			}

			if doCodex {
				codexBin := lapruntime.ResolveCodexBinary()
				codexTOML := codexConfigTOMLPath()
				codexMCPCmd := []string{codexBin, "mcp", "add", "lap", "--", exe, "mcp"}
				if codexBin == "" {
					codexMCPCmd[0] = "codex"
				}
				applied := false
				var errMsg string
				if !dryRun {
					if codexBin != "" {
						if out, runErr := exec.CommandContext(cmd.Context(), codexMCPCmd[0], codexMCPCmd[1:]...).CombinedOutput(); runErr != nil {
							// Fallback to idempotent direct merge into ~/.codex/config.toml.
							if mergeErr := mergeCodexMCPConfigTOML(codexTOML, exe); mergeErr != nil {
								errMsg = strings.TrimSpace(string(out)) + "; fallback merge failed: " + mergeErr.Error()
							} else {
								applied = true
							}
						} else {
							applied = true
						}
					} else {
						if mergeErr := mergeCodexMCPConfigTOML(codexTOML, exe); mergeErr != nil {
							errMsg = "codex CLI not found in PATH or ChatGPT/Codex app bundle; fallback merge failed: " + mergeErr.Error()
						} else {
							applied = true
						}
					}
				}
				codexAction := map[string]any{
					"target":  "codex-mcp",
					"path":    codexTOML,
					"applied": applied,
					"note":    errMsg,
				}
				if codexBin != "" {
					codexAction["command"] = strings.Join(codexMCPCmd, " ")
				}
				actions = append(actions, codexAction)
			}

			if doAntigravity {
				agyBin := findAntigravityCLI()
				mcpConfigPath := antigravityMCPConfigPath()
				applied := false
				var errMsg string
				if agyBin != "" {
					agyMCPCmd := []string{agyBin, "mcp", "add", "lap", "--", exe, "mcp"}
					if !dryRun {
						if out, runErr := exec.CommandContext(cmd.Context(), agyMCPCmd[0], agyMCPCmd[1:]...).CombinedOutput(); runErr != nil {
							// Fallback to merging ~/.gemini/config/mcp_config.json when agy CLI fails.
							if mergeErr := mergeAntigravityMCPConfig(mcpConfigPath, exe); mergeErr != nil {
								errMsg = strings.TrimSpace(string(out)) + "; fallback merge failed: " + mergeErr.Error()
							} else {
								applied = true
							}
						} else {
							applied = true
						}
					}
					actions = append(actions, map[string]any{
						"target":  "antigravity-mcp",
						"command": strings.Join(agyMCPCmd, " "),
						"path":    mcpConfigPath,
						"applied": applied,
						"note":    errMsg,
					})
				} else {
					if !dryRun {
						if mergeErr := mergeAntigravityMCPConfig(mcpConfigPath, exe); mergeErr != nil {
							errMsg = mergeErr.Error()
						} else {
							applied = true
						}
					}
					actions = append(actions, map[string]any{
						"target":  "antigravity-mcp",
						"path":    mcpConfigPath,
						"applied": applied,
						"note":    errMsg,
					})
				}

				// Install official Antigravity lifecycle hooks (`~/.gemini/config/hooks.json`) for
				// SessionStart, PreInvocation, and Stop across Antigravity App, IDE, and CLI.
				hooksPath := antigravityHooksConfigPath()
				hooksApplied := false
				var hooksErr string
				if !dryRun {
					if err := mergeAntigravityHooksConfig(hooksPath, exe); err != nil {
						hooksErr = err.Error()
					} else {
						hooksApplied = true
					}
				}
				actions = append(actions, map[string]any{
					"target":  "antigravity-hooks",
					"path":    hooksPath,
					"applied": hooksApplied,
					"note":    hooksErr,
				})

				// Stage optional Antigravity App Sidecar definition (`~/.gemini/config/sidecars/lap-bridge/sidecar.json`).
				// Security boundary: NEVER edit config.json/user_config.json to auto-enable the sidecar;
				// the user opts in explicitly inside Antigravity App > Automations/Sidecars.
				sidecarPath := antigravitySidecarConfigPath()
				sidecarApplied := false
				sidecarNote := "disabled by default; enable 'LAP Peer Wakeup Bridge' in Antigravity App for idle App wakeup"
				if !dryRun {
					if err := writeAntigravitySidecarConfig(sidecarPath, exe); err != nil {
						sidecarNote = err.Error()
					} else {
						sidecarApplied = true
					}
				}
				actions = append(actions, map[string]any{
					"target":  "antigravity-sidecar",
					"path":    sidecarPath,
					"applied": sidecarApplied,
					"note":    sidecarNote,
				})
			}

			if doDeepSeek {
				targets := deepSeekHarnessProfilePatchTargets()
				if len(targets) == 0 {
					if dshDir := deepSeekHarnessConfigDir(); dshDir != "" {
						targets = []dshPatchTarget{{
							profile:    "desktop",
							targetName: "deepseek-harness-desktop-mcp",
							path:       filepath.Join(dshDir, "profiles", "desktop", "cordis.patch.yml"),
						}}
					}
				}
				for _, t := range targets {
					applied := false
					var errMsg string
					if !dryRun {
						if err := mergeDeepSeekHarnessMCPConfigYAML(t.path, exe); err != nil {
							errMsg = err.Error()
						} else {
							applied = true
						}
					}
					actions = append(actions, map[string]any{
						"target":  t.targetName,
						"path":    t.path,
						"applied": applied,
						"note":    errMsg,
					})
				}
			}

			plan["actions"] = actions
			if jsonMode {
				return printJSON(plan)
			}
			ui := newTerminalUI(os.Stdout)
			mode := "Applied"
			if dryRun {
				mode = "Dry-run plan"
			}
			ui.line(ui.style(ui.title, fmt.Sprintf("LAP setup (%s)", mode)))
			rows := make([][]string, 0, len(actions))
			for _, a := range actions {
				detail, _ := a["command"].(string)
				if detail == "" {
					detail, _ = a["path"].(string)
				}
				status := "planned"
				if applied, _ := a["applied"].(bool); applied {
					status = "ok"
				} else if note, _ := a["note"].(string); note != "" {
					status = "warn"
					detail = detail + " (" + note + ")"
				}
				rows = append(rows, []string{fmt.Sprint(a["target"]), ui.statusBadge(status), detail})
			}
			ui.renderTable([]string{"TARGET", "STATUS", "DETAIL"}, rows)
			ui.line(ui.style(ui.muted, "Skills CLI: npx skills add OffloopHQ/local-agent-protocol"))
			return nil
		},
	}
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Preview setup actions without modifying files or MCP configs")
	cmd.Flags().BoolVar(&doSkill, "skill", false, "Install ~/.agents/skills/agents/SKILL.md stub")
	cmd.Flags().BoolVar(&doClaude, "claude", false, "Install Claude Code Skill stub and register `agents mcp`")
	cmd.Flags().BoolVar(&doCodex, "codex", false, "Register `agents mcp` in Codex CLI/Desktop")
	cmd.Flags().BoolVar(&doAntigravity, "antigravity", false, "Install Skill stub, hooks.json, staged sidecar.json, and register `agents mcp` in Google Antigravity")
	cmd.Flags().BoolVar(&doDeepSeek, "deepseek-harness", false, "Install Skill stub and register `agents mcp` in DeepSeek Harness (`dsh`) profile cordis.patch.yml")
	cmd.Flags().BoolVar(&doAll, "all", false, "Configure Skill + Claude Code + Codex + Antigravity + DeepSeek Harness MCP/hooks together")
	cmd.Flags().BoolVar(&ifPresent, "if-present", false, "Upgrade-safe refresh of already-installed non-privileged LAP configs (never enables privileged host permissions)")
	cmd.Flags().BoolVar(&noSkill, "no-skill", false, "Skip Skill stub refresh during --if-present (used when `agents skill install --if-present` runs separately)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func findAntigravityCLI() string {
	if bin, err := exec.LookPath("agy"); err == nil {
		return bin
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		fallback := filepath.Join(home, ".local", "bin", "agy")
		if _, err := os.Stat(fallback); err == nil {
			return fallback
		}
	}
	return ""
}

func antigravityConfigDir() string {
	if base := strings.TrimSpace(os.Getenv("LAP_ANTIGRAVITY_HOME")); base != "" {
		return filepath.Join(base, "config")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".gemini", "config")
}

func antigravityMCPConfigPath() string {
	dir := antigravityConfigDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "mcp_config.json")
}

func antigravityHooksConfigPath() string {
	dir := antigravityConfigDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "hooks.json")
}

func antigravitySidecarConfigPath() string {
	dir := antigravityConfigDir()
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "sidecars", "lap-bridge", "sidecar.json")
}

func mergeAntigravityHooksConfig(hooksPath, exe string) error {
	if hooksPath == "" {
		return fmt.Errorf("cannot resolve Antigravity hooks.json path")
	}
	if err := os.MkdirAll(filepath.Dir(hooksPath), 0o755); err != nil {
		return err
	}
	root := map[string]any{}
	if data, err := os.ReadFile(hooksPath); err == nil && len(strings.TrimSpace(string(data))) > 0 {
		if err := json.Unmarshal(data, &root); err != nil {
			return fmt.Errorf("parse existing %s: %w", hooksPath, err)
		}
	}
	handler := func(event string) []map[string]any {
		return []map[string]any{{
			"type":    "command",
			"command": fmt.Sprintf("%q hook-check --event %s", exe, event),
			"timeout": 5,
		}}
	}
	root["lap-peer-inbox"] = map[string]any{
		"SessionStart":  handler("SessionStart"),
		"PreInvocation": handler("PreInvocation"),
		"Stop":          handler("Stop"),
	}
	encoded, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	return os.WriteFile(hooksPath, encoded, 0o644)
}

func writeAntigravitySidecarConfig(sidecarPath, exe string) error {
	if sidecarPath == "" {
		return fmt.Errorf("cannot resolve Antigravity sidecar.json path")
	}
	if err := os.MkdirAll(filepath.Dir(sidecarPath), 0o755); err != nil {
		return err
	}
	cfg := map[string]any{
		"display_name":   "LAP Peer Wakeup Bridge",
		"description":    "Optional Local Agent Protocol wakeup bridge for Antigravity App using official `agentapi send-message` over a local 0600 Unix socket.",
		"command":        exe,
		"args":           []string{"__internal", "antigravity-sidecar"},
		"restart_policy": "always",
	}
	encoded, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	return os.WriteFile(sidecarPath, encoded, 0o644)
}

func mergeAntigravityMCPConfig(configPath, exe string) error {
	if configPath == "" {
		return fmt.Errorf("cannot resolve Antigravity mcp_config.json path")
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
	servers["lap"] = map[string]any{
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

func newAPICmd() *cobra.Command {
	apiCmd := &cobra.Command{
		Use:   "api",
		Short: "Self-documenting LAP v0.1 RPC catalog (list / describe)",
	}

	var listJSON bool
	listCmd := &cobra.Command{
		Use:   "list",
		Short: "List all LAP v0.1 RPC methods and notifications",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if wantsJSON(cmd, listJSON) {
				_, err := os.Stdout.Write(spec.MethodsV01JSON)
				return err
			}
			var cat struct {
				Methods []struct {
					Method  string `json:"method"`
					Kind    string `json:"kind"`
					Summary string `json:"summary"`
				} `json:"methods"`
			}
			if err := json.Unmarshal(spec.MethodsV01JSON, &cat); err != nil {
				return err
			}
			rows := make([][]string, 0, len(cat.Methods))
			for _, m := range cat.Methods {
				rows = append(rows, []string{m.Method, m.Kind, m.Summary})
			}
			newTerminalUI(os.Stdout).renderTable([]string{"METHOD", "KIND", "SUMMARY"}, rows)
			return nil
		},
	}
	listCmd.Flags().BoolVar(&listJSON, "json", false, "Emit machine-readable JSON")

	describeCmd := &cobra.Command{
		Use:   "describe <method>",
		Short: "Print the exact JSON schema contract for a LAP RPC method",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			var cat struct {
				Methods []map[string]any `json:"methods"`
			}
			if err := json.Unmarshal(spec.MethodsV01JSON, &cat); err != nil {
				return err
			}
			for _, m := range cat.Methods {
				if m["method"] == args[0] {
					return printJSON(m)
				}
			}
			return fmt.Errorf("unknown LAP method: %s", args[0])
		},
	}

	apiCmd.AddCommand(listCmd, describeCmd)
	return apiCmd
}

func newMCPCmd() *cobra.Command {
	var (
		allTools         bool
		brokerInternal   bool
		httpAddr         string
		httpPath         string
		authToken        string
		allowNonLoopback bool
	)
	cmd := &cobra.Command{
		Use:   "mcp",
		Short: "Run the compact LAP MCP server (auto-reused on-demand UDS broker by default; --http for loopback Streamable HTTP)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if brokerInternal {
				return mcpserver.ServeBroker(cmd.Context(), buildinfo.Version(), mcpserver.BrokerOptions{})
			}
			includeAll := allTools || os.Getenv("LAP_MCP_ALL_TOOLS") == "1"
			addr := strings.TrimSpace(httpAddr)
			if addr == "" {
				addr = strings.TrimSpace(os.Getenv("LAP_MCP_HTTP_ADDR"))
			}
			if addr != "" {
				token := strings.TrimSpace(authToken)
				if token == "" {
					token = strings.TrimSpace(os.Getenv("LAP_MCP_HTTP_TOKEN"))
				}
				return mcpserver.ServeHTTPWithOptions(cmd.Context(), buildinfo.Version(), mcpserver.HTTPOptions{
					Addr:             addr,
					Path:             httpPath,
					IncludeAllTools:  includeAll,
					AuthToken:        token,
					AllowNonLoopback: allowNonLoopback,
				})
			}
			return mcpserver.ServeStdioWithOptions(cmd.Context(), buildinfo.Version(), includeAll)
		},
	}
	cmd.Flags().BoolVar(&allTools, "all-tools", false, "Also register legacy/CLI-overlap MCP tools (session_handoff, session_adopt, agent_steer, agent_interrupt, inbox_read, task_board, workflow_run, lap_api_describe)")
	cmd.Flags().BoolVar(&brokerInternal, "broker-internal", false, "Internal: run the on-demand shared UDS MCP broker process")
	_ = cmd.Flags().MarkHidden("broker-internal")
	cmd.Flags().StringVar(&httpAddr, "http", "", "Opt-in Streamable HTTP listen address (loopback-only by default, e.g. 127.0.0.1:8787; env: LAP_MCP_HTTP_ADDR)")
	cmd.Flags().StringVar(&httpPath, "http-path", "/mcp", "HTTP mount path for Streamable HTTP MCP (default /mcp)")
	cmd.Flags().StringVar(&authToken, "auth-token", "", "Optional Bearer token required on HTTP MCP requests (env: LAP_MCP_HTTP_TOKEN)")
	cmd.Flags().BoolVar(&allowNonLoopback, "allow-non-loopback", false, "Explicitly allow --http to bind a non-loopback address (disabled by default for security)")
	return cmd
}

type runningMCPProcess struct {
	PID       int    `json:"pid"`
	StartedAt string `json:"startedAt"`
	Command   string `json:"command"`
	Stale     bool   `json:"stale"`
}

func detectRunningMCPProcesses(currentBinPath string) (all []runningMCPProcess, stale []runningMCPProcess) {
	all = []runningMCPProcess{}
	stale = []runningMCPProcess{}
	if runtime.GOOS == "windows" {
		return all, stale
	}
	var binMtime time.Time
	if strings.TrimSpace(currentBinPath) != "" {
		if fi, err := os.Stat(currentBinPath); err == nil {
			binMtime = fi.ModTime()
		}
	}
	cmd := exec.Command("ps", "-axo", "pid=,lstart=,command=")
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	out, err := cmd.Output()
	if err != nil {
		return all, stale
	}
	myPID := os.Getpid()
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || !strings.Contains(line, " mcp") {
			continue
		}
		fields := strings.Fields(line)
		// Expected: <pid> <Dow> <Mon> <DD> <HH:MM:SS> <YYYY> <command...>
		if len(fields) < 8 {
			continue
		}
		pid, pErr := strconv.Atoi(fields[0])
		if pErr != nil || pid <= 0 || pid == myPID {
			continue
		}
		cmdStr := strings.Join(fields[6:], " ")
		if !strings.Contains(cmdStr, "agents mcp") && !strings.HasSuffix(fields[6], "/agents") {
			continue
		}
		if len(fields) < 8 || fields[7] != "mcp" {
			continue
		}
		startStr := strings.Join(fields[1:6], " ")
		startedAt, tErr := time.ParseInLocation("Mon Jan 2 15:04:05 2006", startStr, time.Local)
		isStale := false
		startedISO := startStr
		if tErr == nil {
			startedISO = startedAt.UTC().Format(time.RFC3339)
			if !binMtime.IsZero() && startedAt.Before(binMtime.Add(-2*time.Second)) {
				isStale = true
			}
		}
		proc := runningMCPProcess{
			PID:       pid,
			StartedAt: startedISO,
			Command:   cmdStr,
			Stale:     isStale,
		}
		all = append(all, proc)
		if isStale {
			stale = append(stale, proc)
		}
	}
	return all, stale
}
