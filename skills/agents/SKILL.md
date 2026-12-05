---
name: agents
description: Coordinate local coding agents across Claude Code, Codex (CLI & Desktop), Claude Desktop/Cowork, OpenCode, Google Antigravity (`agy`), and Gemini/ACP via the Local Agent Protocol (LAP) CLI (`agents`). Use to discover and search all local sessions, progressively inspect transcripts, hand off context across harnesses, spawn worktree-isolated subagents, steer running turns over `.sock` UDS, or run single-pass Python/YAML multi-agent workflows. ALWAYS load this skill before running `agents` commands.
metadata:
  lap-stub: "2"
---

## Read Full Documentation (once per session)

**Before your first `agents` command in a session, run:**

```bash
agents skill # IMPORTANT! do not use | head here. read in full!
```

This prints the complete, version-exact playbook directly from the installed `agents` binary — including session discovery filters, progressive transcript inspection (`summary` / `outline` / `slice`), optimistic-locked mid-turn steering (`expectedTurnId`), Git worktree isolation, single-pass code-driven workflows (`lap_workflow.py`), and critical pitfalls.

**Do NOT skip this step** and do NOT pipe through `head` or `tail`.

## Minimal Quickstart (after reading `agents skill`)

```bash
# List live active sessions (add --all for full history across Codex, Claude, OpenCode, Antigravity)
agents ls --json
agents ls --all --driver antigravity --limit 20 --json
agents ls --all --driver codex --limit 20 --json

# Search across all local transcripts (SQLite FTS5 BM25)
agents search "auth middleware" --json

# Progressive transcript inspection (never cat raw JSONL files)
agents inspect lap://antigravity/<id> --view summary --json
agents inspect lap://codex/<id> --view summary --json
agents inspect lap://codex/<id> --view slice --turns 1:5 --json

# Cross-harness context handoff
agents handoff lap://claude-code/<id> --to codex --budget 2000 --json

# Spawn worktree-isolated subagent or detached .sock peer
agents spawn --driver codex --worktree --prompt "Fix tests" --json
agents spawn --driver codex --bg --prompt "Audit auth" --json
agents steer lap://codex/<id> "Focus on OAuth refresh" --turn <turnId> --json
```

If `agents` is not in `PATH`, install it from the `local-agent-protocol` repo with `make install` (installs to `~/.local/bin/agents`) and wire MCP/Skills with `agents setup --all`.
