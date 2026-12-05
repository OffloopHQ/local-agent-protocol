# Local Agent Protocol (`agents`)

**One local CLI and open protocol to search sessions, hand off context, run parallel Git worktrees, and orchestrate workflows** across **Claude Code** (CLI, Desktop & Cowork), **OpenAI Codex** (CLI & Desktop), **Google Antigravity** (App 2.0, IDE & `agy` CLI), **OpenCode**, and **Gemini CLI** — with zero background daemon.

Full documentation: **https://local-agent-protocol.vercel.app**

---

## Why `agents`?

If you use more than one local coding agent — say Claude Code in your terminal, Codex in the desktop app, and Google Antigravity in your IDE — your workflow quickly fragments:

- **Fragmented history**: Past fixes and decisions are scattered across separate apps, folders, and log formats.
- **Manual handoffs**: Switching an in-progress task from one agent to another means manually summarizing diffs, files, and context.
- **Workspace collisions**: Running two coding agents on the same repository causes clobbered edits and broken test runs.

`agents` unifies all of your local coding agents from a single self-contained binary — with **no background daemon** and **strictly read-only** access to your existing agent databases.

## Install

```bash
# macOS & Linux (SHA-256 verified, atomic install to ~/.local/bin/agents)
curl -fsSL https://raw.githubusercontent.com/OffloopHQ/local-agent-protocol/main/scripts/install.sh | sh

# Connect the `agents` skill & local tool bridge into Claude Code, Codex, and Antigravity
agents setup --all
```

Or install just the cross-agent Skill stub via the Skills CLI:

```bash
npx skills add OffloopHQ/local-agent-protocol
```

## Quick Examples

```bash
# 1. Check detected coding agents
agents doctor

# 2. List active sessions (or full cross-agent history with --all)
agents ls
agents ls --all --limit 15

# 3. Search past conversations and inspect progressively without dumping huge logs
agents search "token refresh"
agents inspect lap://codex/<session-id> --view summary
agents inspect lap://codex/<session-id> --view slice --turns 1:4

# 4. Hand off an in-progress task between coding agents
agents handoff lap://claude-code/<session-id> --to codex --budget 2000

# 5. Run a parallel agent in an isolated Git worktree with an automatic test gate
agents spawn \
  --driver codex \
  --worktree \
  --role auth-fix \
  --gate "go test ./..." \
  --prompt "Fix the expired OAuth token edge case in internal/auth/"

# 6. Steer a detached background run safely
agents spawn --driver codex --bg --prompt "Audit SQL queries in internal/store" --output json
agents steer lap://codex/<id> "Skip test fixtures" --turn <turnId> --strategy inject
agents stop lap://codex/<id> --cleanup auto
```

## Supported Coding Agents

| Coding Agent | Driver ID | Surfaces Supported | Highlights |
| --- | --- | --- | --- |
| **Claude Code** | `claude-code`, `claude-cowork` | CLI, Desktop Code Tab, Cowork | Live & archived discovery, subscription-safe runs, handoffs, fork/reopen, optional hooks |
| **OpenAI Codex** | `codex` | CLI, ChatGPT & Codex Desktop, Cloud | Read-only SQLite + JSONL discovery, worktree runs, structured JSON, queue/resume |
| **Google Antigravity** | `antigravity` (`agy`) | Antigravity 2.0 App, IDE, `agy` CLI | Read-only SQLite + `transcript.jsonl` discovery, native `--json-schema`, multi-turn `--resume` |
| **OpenCode** | `opencode` | Local CLI & desktop storage | Read-only session discovery & CLI execution |
| **Gemini CLI** | `gemini-cli` | Local chat history & headless runs | Read-only chat discovery & CLI execution |

## Documentation

- **Getting Started**: [Overview](https://local-agent-protocol.vercel.app/docs) · [Installation](https://local-agent-protocol.vercel.app/docs/installation) · [2-Minute Quickstart](https://local-agent-protocol.vercel.app/docs/quickstart)
- **Guides**: [Find & Resume Sessions](https://local-agent-protocol.vercel.app/docs/sessions-and-search) · [Switch Between Agents](https://local-agent-protocol.vercel.app/docs/handoffs) · [Run Parallel Worktrees](https://local-agent-protocol.vercel.app/docs/subagents-and-worktrees) · [Steer & Coordinate Runs](https://local-agent-protocol.vercel.app/docs/steering-and-handoff) · [Use Inside Your Agent](https://local-agent-protocol.vercel.app/docs/integrations) · [Batch & Code Workflows](https://local-agent-protocol.vercel.app/docs/workflows)
- **Concepts & Patterns**: [Architecture Overview](https://local-agent-protocol.vercel.app/docs/architecture) · [Design Patterns & Lifecycle](https://local-agent-protocol.vercel.app/docs/design-patterns)
- **Reference**: [CLI Commands](https://local-agent-protocol.vercel.app/docs/cli) · [Python & TypeScript SDKs](https://local-agent-protocol.vercel.app/docs/sdks) · [Configuration & Troubleshooting](https://local-agent-protocol.vercel.app/docs/configuration) · [Wire Protocol](https://local-agent-protocol.vercel.app/docs/protocol)

## License

Apache-2.0 — see [LICENSE](LICENSE).
