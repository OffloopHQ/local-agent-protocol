package skill

import "fmt"

// StubMarkdown returns the minimal Version-Synced Skill Stub installed at ~/.agents/skills/agents/SKILL.md.
func StubMarkdown() string {
	return `---
name: agents
description: Coordinate local coding agents (Claude Code, Codex, OpenCode, ACP harnesses) via LAP: list sessions, send peer messages, steer running turns, spawn worktree subagents, and search transcripts.
metadata:
  lap-stub: "1"
---
<!-- Installed by "agents init". Remove with "agents uninstall". -->

Run ` + "`agents __internal skill`" + ` and follow the version-exact guide it prints.
Use ` + "`agents api list --json`" + ` and ` + "`agents api describe <method>`" + ` to inspect live LAP RPC schemas.
`
}

// FullGuide prints the version-exact usage guide directly from the installed `agents` binary.
func FullGuide(version string) string {
	return fmt.Sprintf(`# agents CLI — Local Agent Protocol (LAP v0.1, %s)

Use the `+"`agents`"+` CLI (or the `+"`agents mcp`"+` MCP server) to coordinate local coding agents without a global resident daemon.

## Core Commands

- `+"`agents doctor --json`"+` — Check detected local harnesses (Claude Code, Codex, OpenCode, Gemini), terminal substrates (Rex, cmux, tmux), and `+"`~/.agents/lap/`"+` health.
- `+"`agents ls --json [--all]`"+` — List active (and optionally archived) sessions across harnesses after lazy liveness verification.
- `+"`agents search <query> --json`"+` — Search normalized cross-harness session transcripts via SQLite FTS5.
- `+"`agents api list --json`"+` — List all LAP v0.1 RPC methods and notifications.
- `+"`agents api describe <method>`"+` — Inspect exact parameter/result schemas and error codes (e.g. `+"`turn.steer`"+`, `+"`session.spawn`"+`, `+"`session.adopt`"+`).
- `+"`agents mcp`"+` — Run the compact stdio MCP server exposing LAP tools.

## Key Protocol Semantics

1. **Steering vs Messaging**: Use `+"`turn.steer`"+` (with `+"`expectedTurnId`"+`) for mid-turn redirection; use `+"`message.send`"+` for asynchronous peer coordination.
2. **Worktree Isolation**: Parallel write subagents default to `+"`workspace.mode=git_worktree`"+`; clean worktrees are pruned automatically while dirty worktrees are preserved.
3. **Storage**: State lives under `+"`~/.agents/lap/state.db`"+` (override with `+"`LAP_HOME`"+`). Transient peer sockets live in `+"`$XDG_RUNTIME_DIR/lap/`"+` or `+"`$TMPDIR/lap-<uid>/`"+`.
`, version)
}
