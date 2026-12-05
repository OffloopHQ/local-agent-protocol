# Local Agent Protocol (`agents`)

**One CLI to search, coordinate, and run parallel local coding agents** across **Claude Code** (CLI, Desktop & Cowork), **OpenAI Codex** (CLI & Desktop), **Google Antigravity** (App, IDE & `agy` CLI), **OpenCode**, and **Gemini CLI** — with zero background daemon.

Full documentation: **https://local-agent-protocol.vercel.app**

---

## Why `agents`?

If you use more than one local coding agent — say Claude Code in your terminal, Codex in the desktop app, and Google Antigravity in your IDE — your sessions quickly fragment:

- **Lost history**: Past fixes are scattered across incompatible local folders, SQLite stores, and JSONL logs.
- **Manual handoffs**: Moving a task from one tool to another means manually summarizing files, diffs, and conversation context.
- **Git collisions**: Running two agents on the same checkout causes clobbered edits and broken test runs.

`agents` solves all three from a single self-contained binary — with **no always-on background daemon** and **strictly read-only** access to your existing agent databases.

## Install

```bash
# macOS & Linux (SHA-256 verified, atomic install to ~/.local/bin/agents)
curl -fsSL https://raw.githubusercontent.com/OffloopHQ/local-agent-protocol/main/scripts/install.sh | sh

# Connect the `agents` skill & local tool bridge into Claude Code, Codex, and Antigravity
agents setup --all
```

Or install just the lightweight cross-agent Skill stub via the Skills CLI:

```bash
npx skills add OffloopHQ/local-agent-protocol
```

## Quick Examples

### 1. Discover and search every local session

```bash
# Active sessions right now
agents ls

# Full top-level history across Claude Code, Codex, Antigravity, OpenCode & Gemini CLI
agents ls --all --limit 15

# Filter by tool or project directory
agents ls --all --driver antigravity --cwd my-repo --limit 10
agents ls --all --driver codex --cwd my-repo --limit 10

# Full-text search across prompts, replies, tool calls, and filenames
agents search "token refresh" --limit 10
```

Example output:

```text
SESSION URI                         DRIVER       OWNERSHIP  STATUS   CWD
lap://claude-code/7f91c2a8          claude-code  attached   running  ~/Projects/api
lap://codex/01a24571-7170-7162      codex        attached   idle     ~/Projects/api
lap://antigravity/1ce8f80f-42fb     antigravity  attached   running  ~/Projects/api
lap://opencode/ses_019c8e12         opencode     observed   stopped  ~/Projects/web
```

### 2. Inspect long transcripts without dumping raw logs

```bash
# High-level overview: counts, first prompt, latest reply, tools called, files touched
agents inspect lap://codex/<session-id> --view summary

# Compact turn-by-turn outline
agents inspect lap://codex/<session-id> --view outline

# Exact slice of turns capped to a character budget
agents inspect lap://codex/<session-id> --view slice --turns 2:5 --max-chars 8192
```

### 3. Hand off context between coding tools

```bash
# Move a Claude Code debugging session into Codex or Google Antigravity
agents handoff lap://claude-code/<session-id> --to codex --budget 2000
agents handoff lap://codex/<session-id> --to antigravity --budget 2000 --output json
```

The handoff packet automatically includes the working directory, active Git branch, live `git diff --stat`, touched files, and a token-budgeted summary of recent turns.

### 4. Run parallel agents in isolated Git worktrees with test gates

```bash
agents spawn \
  --driver codex \
  --worktree \
  --role auth-fix \
  --gate "go test ./..." \
  --prompt "Fix the expired OAuth token edge case in internal/auth/"
```

- Your main checkout stays completely clean on its current branch.
- If `go test ./...` fails, `agents` feeds stderr back into the agent for a bounded repair attempt.
- Clean worktrees are pruned automatically on `agents stop`; dirty or committed `lap/*` branches are preserved with a diff summary for review.

### 5. Steer detached background runs safely

```bash
# Start a background session hosted on its own private 0600 .sock socket
agents spawn --driver codex --bg --prompt "Audit SQL queries in internal/store" --output json

# Redirect the active turn (guarded by --turn so stale instructions never corrupt a later turn)
agents steer lap://codex/<id> "Skip test fixtures and focus on production queries" \
  --turn <turnId> \
  --strategy inject

# Interrupt or stop cleanly
agents interrupt lap://codex/<id>
agents stop lap://codex/<id> --cleanup auto
```

### 6. Orchestrate batch fan-outs & multi-agent workflows

Run a pooled CSV fan-out directly from the CLI, a declarative `.yaml` DAG, or a zero-dependency Python / TypeScript script:

```bash
# Pooled CSV fan-out across isolated worktrees
agents workflow fanout \
  --csv targets.csv \
  --driver codex \
  --max-concurrency 4 \
  --workspace git_worktree \
  --gate "go test ./..." \
  --prompt "Audit {file} for {focus} and add regression tests."

# Declarative YAML DAG or Python / TypeScript workflow script
agents workflow run pipeline.yaml
agents workflow run audit_fix.py --args '{"env":"staging"}'
```

## Supported Local Agents

| Tool | Driver ID | Surfaces Supported | What Works Out of the Box |
| --- | --- | --- | --- |
| **OpenAI Codex** | `codex` | CLI, ChatGPT & Codex Desktop, Cloud | Read-only SQLite + JSONL indexing, worktree runs, structured JSON, resume/queue |
| **Claude Code** | `claude-code`, `claude-cowork` | CLI, Desktop Code Tab, Cowork | Live & historical discovery, subscription-safe runs, handoffs, optional hooks |
| **Google Antigravity** | `antigravity` (`agy`) | Antigravity 2.0 App, IDE, `agy` CLI | Read-only SQLite + `transcript.jsonl` indexing, `agy` runs with `--json-schema` & `--resume` |
| **OpenCode** | `opencode` | v2 SQLite & legacy JSON storage | Read-only session indexing & CLI execution |
| **Gemini CLI** | `gemini-cli` | Local chat history & headless runs | Read-only chat indexing & CLI execution |

## Safety & Privacy Guarantees

- **Zero background daemon**: Every command opens `~/.agents/lap/state.db` (SQLite WAL + FTS5) directly and exits cleanly. Detached runs host only a per-session `0600` `.sock` file that disappears when stopped.
- **Strictly read-only host access**: Existing Codex, OpenCode, and Antigravity SQLite databases are opened in `mode=ro`. Credential files (`.key`, OAuth tokens, cookies) are never read.
- **Claude subscription & cache protection**: When running `claude-code` turns, `agents` strips stray `ANTHROPIC_API_KEY` env vars by default (unless `LAP_ALLOW_ANTHROPIC_API_KEY=1`), disables prompt suggestions, and reuses native session IDs for warm prompt caching.

## Command Cheat Sheet

| Command | Purpose |
| --- | --- |
| `agents doctor` | Check detected coding tools, versions, and local state health |
| `agents setup --all` | Connect `agents` skill & local tool bridge into Claude Code, Codex, and Antigravity |
| `agents ls [--all]` | List live active sessions or full cross-tool history |
| `agents search <query>` | Full-text FTS5 search across all local transcripts |
| `agents inspect <uri>` | Progressive transcript viewer (`summary`, `outline`, `slice`) |
| `agents handoff <uri>` | Build a token-budgeted handoff packet for another coding tool |
| `agents run <prompt>` | Run a single turn with optional `--workspace`, `--gate`, and `--output-schema` |
| `agents spawn` | Start a managed `--worktree` or detached `--bg` session |
| `agents steer <uri> <msg>` | Steer an active turn guarded by `--turn <turnId>` |
| `agents adopt <uri>` | Resume, queue into, fork, or reopen an existing CLI/Desktop session |
| `agents send` / `inbox` / `task` | Asynchronous peer messaging and dependency-aware task board |
| `agents workflow fanout` / `run` | Pooled CSV fan-outs, YAML DAGs, and Python/TypeScript workflows |
| `agents update [--check]` | Check for or apply checksum-verified GitHub releases |

## Documentation & License

- **User Documentation**: https://local-agent-protocol.vercel.app
- **Contributor & Architecture Notes**: [AGENTS.md](AGENTS.md), [docs/research-and-architecture.md](docs/research-and-architecture.md), [docs/engineering-log.md](docs/engineering-log.md)
- **License**: Apache-2.0 — see [LICENSE](LICENSE).
