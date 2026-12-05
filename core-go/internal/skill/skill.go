package skill

import "fmt"

// StubMarkdown returns the minimal Version-Synced Skill Stub installed at
// ~/.agents/skills/agents/SKILL.md (and optionally ~/.claude/skills/agents/SKILL.md).
func StubMarkdown() string {
	return `---
name: agents
description: Coordinate local coding agents across Claude Code, Codex (CLI & Desktop), Claude Desktop/Cowork, OpenCode, Google Antigravity (` + "`agy`" + `), and Gemini/ACP via the Local Agent Protocol (LAP) CLI (` + "`agents`" + `). Use to discover and search all local sessions, progressively inspect transcripts, hand off context across harnesses, spawn worktree-isolated subagents, steer running turns over .sock UDS, or run single-pass Python/YAML multi-agent workflows. ALWAYS load this skill before running ` + "`agents`" + ` commands.
metadata:
  lap-stub: "2"
---
<!-- Installed by "agents skill install" / "agents setup". Remove with "agents skill remove". -->

## Read Full Documentation (once per session)

**Before your first ` + "`agents`" + ` command in a session, run:**

` + "```bash" + `
agents skill # IMPORTANT! do not use | head here. read in full!
` + "```" + `

This outputs the complete, version-exact guide directly from the installed ` + "`agents`" + ` binary.
Do NOT pipe through ` + "`head`" + ` or ` + "`tail`" + `.

## Quick Reference

` + "```bash" + `
agents ls --json                         # Active sessions across harnesses
agents ls --all --limit 25 --json        # Historical top-level sessions
agents search "query" --json             # Cross-harness FTS5 search
agents inspect <uri> --view summary      # Progressive disclosure (summary|outline|slice)
agents handoff <uri> --to codex --json   # Cross-harness context handoff
agents spawn --driver codex --worktree --prompt "..." --json
` + "```" + `
`
}

// FullGuide prints the version-exact usage guide directly from the installed `agents` binary.
func FullGuide(version string) string {
	return fmt.Sprintf(`# agents CLI — Local Agent Protocol (LAP v0.1, %s)

LAP coordinates local coding agents across **Codex (CLI + Desktop)**, **Claude Code (CLI + Desktop Code Tab & Cowork)**, **OpenCode**, **Google Antigravity (App, IDE & `+"`agy`"+` CLI)**, and **ACP harnesses (Gemini CLI)** with **zero global resident daemon**:
- **Tier 1 (Live Peer Control)**: Each managed session owns a `+"`0600`"+` Unix Domain Socket (`+"`.sock`"+`) in `+"`$XDG_RUNTIME_DIR/lap/`"+` (Linux) or `+"`$TMPDIR/lap-<uid>/`"+` (macOS).
- **Tier 2 (Durable Control Plane)**: SQLite WAL + FTS5 at `+"`~/.agents/lap/state.db`"+` (override with `+"`LAP_HOME`"+`).

## 1. Choose the Right Execution Mode (Save Tokens!)

1. **CLI + Skill (Preferred in Terminal Coding Agents)**:
   Call `+"`agents ... --json`"+` directly. Zero MCP schema bloat in your system prompt.
2. **Single-Pass Code-Driven Workflows (Best for Multi-Step / Fan-Out)**:
   Instead of 15 sequential tool calls, run a single Python/YAML workflow:
   `+"```bash" + `
   agents workflow run pipeline.yaml --json
   agents workflow fanout --input items.csv --driver codex --concurrency 4 --prompt "Audit {{row.file}}" --json
   ` + "```" + `
   Or import `+"`sdk/python/lap_workflow.py`"+` (`+"`await agent(prompt, driver=..., schema=...)`"+`).
3. **MCP Server (Best for Desktop / GUI Clients)**:
   Run `+"`agents mcp`"+` (configured automatically via `+"`agents setup --claude --codex --antigravity`"+`).

## 2. Session Discovery, Search & Progressive Inspection

` + "```bash" + `
# Refresh local host index (uncapped session discovery across Codex, Claude, OpenCode, Antigravity; incremental by mtime)
agents sync --json
agents sync --full --json                # Optional: backfill full-text FTS5 for every historical JSONL

# List sessions (defaults to live active sessions)
agents ls --json
agents ls --all --limit 30 --json        # Top-level historical sessions (excludes subagent noise by default)
agents ls --all --driver antigravity --limit 20 --json
agents ls --all --driver codex --cwd myrepo --json
agents ls --all --include-subagents --json

# Cross-harness FTS5 search
agents search "token refresh" --limit 10 --json

# Progressive transcript disclosure (NEVER cat raw ~/.codex, ~/.claude, or ~/.gemini/antigravity JSONL files!)
# Any discovered historical session (e.g. lap://antigravity/<id>) is lazily indexed on demand when inspected or handed off.
agents inspect <session-uri> --view summary --json
agents inspect <session-uri> --view outline --json
agents inspect <session-uri> --view slice --turns 1:5 --json

# Generate a bounded cross-harness handoff packet (includes git diff --stat & touched files)
agents handoff <session-uri> --to codex --budget 2000 --json
` + "```" + `

## 3. Spawning, Worktree Isolation & Optimistic Steering

` + "```bash" + `
# Isolated parallel write subagent in its own Git worktree (branch prefix lap/)
agents spawn --driver codex --worktree --prompt "Fix failing unit tests" --json
agents stop <session-uri> --cleanup auto --json   # Prunes clean worktree; preserves dirty/committed worktree

# Detached background peer hosted on its own 0600 .sock UDS
agents spawn --driver claude-code --bg --prompt "Refactor auth module" --json
# Mid-turn steering REQUIRES expectedTurnId (--turn) for optimistic concurrency:
agents steer <session-uri> "Keep backward-compatible API" --turn <turnId> --strategy inject --json
agents interrupt <session-uri> --json
agents stop <session-uri> --json

# Asynchronous peer mailbox & task board
agents send <target-uri> "Schema updated in PR #42" --from lap://codex/main --json
agents inbox <my-uri> --ack --json

# Adopt a legacy/desktop session (Codex queue/resume/fork, Claude --resume/--desktop, OpenCode attach, Antigravity --resume)
agents adopt <session-uri> --on-conflict queue --prompt "Continue with tests" --json
` + "```" + `

## 4. Setup, Diagnostics & Self-Describing RPC Schema

` + "```bash" + `
agents doctor --json                     # Detect installed harnesses, terminal substrates & DB health
agents setup --dry-run --all --json      # Preview Skill + Claude/Codex MCP + Hooks wiring
agents api list --json                   # List all LAP v0.1 JSON-RPC methods
agents api describe turn.steer           # Inspect exact schema & error codes
` + "```" + `

## 5. Critical Rules & Pitfalls to Avoid

- **Never read vendor internals directly**: Do NOT write to `+"`~/.codex/state_*.sqlite`"+` or `+"`~/.gemini/antigravity/conversation_summaries.db`"+`, and never read `+"`~/.claude/**/*.key`"+` or `+"`~/.gemini/**/oauth_creds.json`"+`. Let `+"`agents sync`"+` / `+"`agents inspect`"+` handle read-only access safely.
- **Always pass `+"`--turn <turnId>`"+` on `+"`agents steer`"+`**: If the turn already finished, LAP returns `+"`rejected_turn_ended`"+` rather than silently corrupting the next turn.
- **Always use `+"`--worktree`"+` for concurrent writers**: Clean worktrees are auto-pruned on `+"`agents stop --cleanup auto`"+`; dirty worktrees are preserved and returned in `+"`worktreeArtifact`"+`.
- **Use `+"`--no-sync`"+` on rapid follow-up `+"`ls`"+` / `+"`search`"+` calls** once you have just synced in the same turn.
`, version)
}
