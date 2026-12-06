package skill

import "fmt"

// StubMarkdown returns the minimal Version-Synced Skill Stub installed at
// ~/.agents/skills/agents/SKILL.md (and optionally ~/.claude/skills/agents/SKILL.md).
func StubMarkdown() string {
	return `---
name: agents
description: Coordinate local coding agents across Claude Code, Codex (CLI & Desktop), Claude Desktop/Cowork, OpenCode, Google Antigravity (` + "`agy`" + `), and Gemini/ACP via the Local Agent Protocol (LAP) MCP server (` + "`lap`" + `) and CLI (` + "`agents`" + `). Use to discover and search all local sessions, progressively inspect transcripts and screenshots/artifacts, hand off context across harnesses, spawn worktree-isolated subagents, steer running turns over .sock UDS, or manage the shared task board. ALWAYS load this skill before coordinating local sessions.
metadata:
  lap-stub: "3"
---
<!-- Installed by "agents skill install" / "agents setup". Remove with "agents skill remove". -->

## Prefer ` + "`lap`" + ` MCP Tools First (CLI Fallback)

When the ` + "`lap`" + ` MCP server is connected, **call its MCP tools directly** instead of shelling out to ` + "`agents`" + `:

- **Discover sessions**: ` + "`agents_list({includeArchived: true, since: \"7d\", limit: 30})`" + ` (compact Markdown by default; pass ` + "`noSync: true`" + ` on follow-up calls)
- **Full-text search**: ` + "`sessions_search({query: \"...\", driver, cwd, since, limit: 15})`" + `
- **Progressive read & multimodal media**: ` + "`session_read({sessionUri, view: \"summary\" | \"outline\" | \"slice\" | \"files\" | \"media\", includeImages: true})`" + `
- **Handoff & adopt**: ` + "`session_handoff({sessionUri, targetDriver, budget: 2500})`" + `, ` + "`session_adopt({sessionUri, onConflict: \"fork\"})`" + `
- **Subagent orchestration**: ` + "`agent_spawn({driver, worktree: true, prompt, gateCommand})`" + `, ` + "`agent_steer`" + `, ` + "`agent_interrupt`" + `, ` + "`agent_send`" + `, ` + "`agent_wait`" + `, ` + "`agent_stop`" + `
- **Mailbox & DAG task board**: ` + "`inbox_read`" + `, ` + "`task_board({action: \"list\"|\"create\"|\"claim\"|\"update\"})`" + `

## CLI Fallback & Full Version-Synced Guide

If ` + "`lap`" + ` MCP tools are unavailable in your environment, run:

` + "```bash" + `
agents skill # IMPORTANT! do not use | head here. read in full!
` + "```" + `

Quick CLI equivalents:
` + "```bash" + `
agents ls --all --since 7d --limit 30 --json
agents search "query" --json
agents inspect <uri> --view summary --json
agents handoff <uri> --to codex --json
agents spawn --driver codex --worktree --prompt "..." --json
` + "```" + `
`
}

// FullGuide prints the version-exact usage guide directly from the installed `agents` binary.
func FullGuide(version string) string {
	return fmt.Sprintf(`# Local Agent Protocol (LAP v0.1, %s) — MCP & CLI Guide

LAP coordinates local coding agents across **Codex (CLI + Desktop)**, **Claude Code (CLI + Desktop Code Tab & Cowork)**, **OpenCode**, **Google Antigravity (App, IDE & `+"`agy`"+` CLI)**, and **ACP harnesses (Gemini CLI)** with **zero global resident daemon**:
- **Tier 1 (Live Peer Control)**: Each managed session owns a `+"`0600`"+` Unix Domain Socket (`+"`.sock`"+`) in `+"`$XDG_RUNTIME_DIR/lap/`"+` (Linux) or `+"`$TMPDIR/lap-<uid>/`"+` (macOS).
- **Tier 2 (Durable Control Plane)**: SQLite WAL + FTS5 at `+"`~/.agents/lap/state.db`"+` (override with `+"`LAP_HOME`"+`).

## 1. Execution Mode Priority

1. **LAP MCP Tools (Preferred whenever `+"`lap`"+` MCP server is connected)**:
   Fast, token-budgeted Markdown responses by default (`+"`format: \"markdown\"`"+`, or `+"`format: \"json\"`"+` for flattened JSON), built-in 15s sync TTL, MCP progress notifications, and native multimodal `+"`ImageContent`"+` + `+"`ResourceLink`"+` support for session screenshots and artifacts:
   - `+"`agents_list`"+` (`+"`includeArchived`"+`, `+"`since`"+`, `+"`driver`"+`, `+"`cwd`"+`, `+"`limit`"+`, `+"`cursor`"+`, `+"`noSync`"+`)
   - `+"`sessions_search`"+` (`+"`query`"+`, `+"`driver`"+`, `+"`cwd`"+`, `+"`since`"+`, `+"`limit`"+`)
   - `+"`session_read`"+` (`+"`sessionUri`"+`, `+"`view: \"summary\"|\"outline\"|\"slice\"|\"files\"|\"media\"`"+`, `+"`turnStart`"+`, `+"`turnEnd`"+`, `+"`maxChars`"+`, `+"`includeImages`"+`)
   - `+"`session_handoff`"+` (`+"`sessionUri`"+`, `+"`targetDriver`"+`, `+"`budget`"+`)
   - `+"`session_adopt`"+` (`+"`sessionUri`"+`, `+"`onConflict`"+`, `+"`prompt`"+`, `+"`desktop`"+`, `+"`background`"+`)
   - `+"`agent_spawn`"+`, `+"`agent_send`"+`, `+"`agent_steer`"+`, `+"`agent_interrupt`"+`, `+"`agent_wait`"+`, `+"`agent_stop`"+`
   - `+"`inbox_read`"+`, `+"`task_board`"+`, `+"`lap_api_describe`"+`
   - MCP Resource Templates: `+"`lap://{driver}/{id}`"+`, `+"`lap://{driver}/{id}/files`"+`, `+"`lap://{driver}/{id}/media/{name}`"+`
   - MCP Prompts: `+"`weekly_recap`"+`, `+"`cross_agent_handoff`"+`, `+"`parallel_worktree_fix`"+`
2. **CLI Fallback (`+"`agents ... --json`"+`)**:
   Use when running in a shell-only environment without MCP configured.
3. **Single-Pass Code-Driven Workflows (Best for Multi-Step / Fan-Out)**:
   `+"```bash" + `
   agents workflow run pipeline.yaml --json
   agents workflow fanout --input items.csv --driver codex --concurrency 4 --prompt "Audit {{row.file}}" --json
   ` + "```" + `

## 2. CLI Fallback Reference: Discovery, Search & Progressive Inspection

` + "```bash" + `
# Refresh local host index (watermarked incremental sync)
agents sync --json
agents sync --full --json                # Optional: backfill full-text FTS5 for every historical JSONL

# List sessions (flattened JSON without raw capabilitiesJson)
agents ls --json
agents ls --all --since 7d --limit 30 --json
agents ls --all --driver antigravity --since 24h --limit 20 --json
agents ls --all --driver codex --cwd myrepo --json
agents ls --all --include-subagents --json

# Cross-harness FTS5 search
agents search "token refresh" --limit 10 --json

# Progressive transcript disclosure (NEVER cat raw ~/.codex, ~/.claude, or ~/.gemini/antigravity JSONL files!)
agents inspect <session-uri> --view summary --json
agents inspect <session-uri> --view outline --json
agents inspect <session-uri> --view slice --turns 1:5 --json
agents inspect <session-uri> --view files --json
agents inspect <session-uri> --view media --json

# Generate a bounded cross-harness handoff packet (includes git diff --stat & touched files)
agents handoff <session-uri> --to codex --budget 2500 --json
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
agents setup --all --json                # Wire Skill + Claude/Codex/Antigravity MCP + Hooks
agents api list --json                   # List all LAP v0.1 JSON-RPC methods
agents api describe turn.steer           # Inspect exact schema & error codes
` + "```" + `

## 5. Critical Rules & Pitfalls to Avoid

- **Never read vendor internals directly**: Do NOT write to `+"`~/.codex/state_*.sqlite`"+` or `+"`~/.gemini/antigravity/conversation_summaries.db`"+`, and never read `+"`~/.claude/**/*.key`"+` or `+"`~/.gemini/**/oauth_creds.json`"+`. Let LAP MCP tools or `+"`agents sync`"+` / `+"`agents inspect`"+` handle read-only access safely.
- **Always pass `+"`expectedTurnId`"+` / `+"`--turn <turnId>`"+` on steer**: If the turn already finished, LAP returns `+"`rejected_turn_ended`"+` rather than silently corrupting the next turn.
- **Always use `+"`worktree: true`"+` / `+"`--worktree`"+` for concurrent writers**: Clean worktrees are auto-pruned on stop (`+"`auto`"+`); dirty worktrees are preserved and returned in `+"`worktreeArtifact`"+`.
- **Use `+"`noSync: true`"+` / `+"`--no-sync`"+` on rapid follow-up reads** once you have just synced in the same turn.
`, version)
}
