# Local Agent Protocol (`agents`)

**One CLI to search, coordinate, and run parallel local coding agents** across Claude Code (CLI, Desktop & Cowork), OpenAI Codex (CLI & Desktop), OpenCode, and Gemini CLI — with zero background daemon.

Full documentation: **https://local-agent-protocol.vercel.app**

## What You Can Do

- **Find any past session in milliseconds** — Full-text search across every Claude Code, Codex Desktop, OpenCode, and Gemini session on your machine, without touching or modifying their files.
- **Hand off context between tools** — Move a task from Claude Code to Codex (or vice versa) with `agents handoff`, including git diff stats, touched files, and a token-budgeted summary.
- **Run parallel agents safely** — Isolate concurrent coding tasks in dedicated `lap/*` Git worktrees (`--worktree`), verify results automatically with `--gate "go test ./..."`, and auto-prune clean branches on stop.
- **Steer background runs** — Spawn detached sessions over private `0600` `.sock` Unix sockets and nudge or stop them cleanly.
- **Use inside Claude Code & Codex** — Install the lightweight `agents` skill so your active agent can search history or delegate work in plain English.

## Install

```bash
# macOS & Linux (SHA-256 verified, installs to ~/.local/bin/agents)
curl -fsSL https://raw.githubusercontent.com/OffloopHQ/local-agent-protocol/main/scripts/install.sh | sh

# Connect the `agents` skill & tool bridge into Claude Code and Codex
agents setup --all
```

Or install the skill directly via the Skills CLI:

```bash
npx skills add OffloopHQ/local-agent-protocol
```

## Quick Examples

```bash
# See active sessions (add --all for full history across every coding tool)
agents ls
agents ls --all --limit 20

# Search across every past conversation
agents search "token refresh"

# Inspect a session progressively without dumping huge raw files
agents inspect lap://codex/<id> --view summary
agents inspect lap://codex/<id> --view slice --turns 1:5

# Hand off a Claude Code session to Codex
agents handoff lap://claude-code/<id> --to codex --budget 2000

# Run Codex in an isolated Git worktree with an automatic test gate
agents spawn --driver codex --worktree --gate "go test ./..." --prompt "Fix failing auth tests"

# Check for updates
agents update --check
```

## Supported Local Agents

| Tool | Surfaces Supported | How `agents` Integrates |
| --- | --- | --- |
| **OpenAI Codex** | CLI, ChatGPT / Codex Desktop, Cloud | Read-only SQLite + JSONL indexing, native `codex` CLI execution & queue/resume |
| **Claude Code** | CLI, Desktop Code Tab, Cowork | Live session discovery, native `claude` CLI execution (subscription-safe), optional Hooks |
| **OpenCode** | v2 SQLite & legacy JSON storage | Read-only session indexing & native CLI execution |
| **Gemini CLI** | Local chat history & headless runs | Read-only chat indexing & CLI execution |

## Documentation & Contributing

- **User Documentation**: https://local-agent-protocol.vercel.app
- **Contributor & Architecture Notes**: [AGENTS.md](AGENTS.md), [docs/research-and-architecture.md](docs/research-and-architecture.md), [docs/engineering-log.md](docs/engineering-log.md)
- **License**: Apache-2.0 — see [LICENSE](LICENSE).
