# Cross-Harness Research & Architecture Reference

This document preserves the Phase 1 empirical research across local coding-agent harnesses and the architectural decisions that shape LAP v0.1.

## 1. Local Harness Storage, IPC & Desktop Coexistence Matrix

Phase 1 explicitly targets **OpenAI Codex (CLI + ChatGPT/Codex Desktop)**, **Claude Code (CLI + Claude Desktop Code Tab & Cowork)**, **OpenCode**, and **ACP-compatible harnesses (Gemini CLI)**. Cursor is intentionally out of scope for Phase 1.

| Harness | Local Storage / Discovery Sources | Live Control / Adoption Surface | Key Coexistence Invariants |
| --- | --- | --- | --- |
| **OpenAI Codex** (`codex-cli` & ChatGPT/Codex Desktop) | Shared `~/.codex/state_*.sqlite` (`threads` table: `id`, `rollout_path`, `cwd`, `title`, `archived`, `git_branch`, `git_origin_url`, `agent_path`, `originator`, `thread_source`, `updated_at_ms`, `preview`), `~/.codex/sessions/YYYY/MM/DD/rollout-*.jsonl`, `~/.codex/archived_sessions/`, `~/.codex/app-server-daemon/loaded-threads.json` | `codex exec --json`, `codex app-server`, `codex queue`, `codex resume`, `codex fork`, `codex cloud list --json` | Open `state_*.sqlite` strictly `mode=ro&_pragma=busy_timeout(3000)`. Never write directly to Codex SQLite or rollout files. |
| **Claude Code CLI** | Live: `claude agents --json [--all]` (`pid`, `cwd`, `kind`, `startedAt`, `sessionId`, `name`, `status`). Passive: `~/.claude/projects/**/*.jsonl` | `claude -p --output-format stream-json --json-schema`, `--resume`, `--fork-session`, Hooks (`PreToolUse`, `UserPromptSubmit` -> `agents hook-check`) | `claude agents --json --all` emits `status: null` for completed background sessions; treat only non-empty non-stopped statuses as `attached`. Never read `*.key` files. |
| **Claude Desktop (Code Tab & Cowork)** | Code Tab metadata: `~/Library/Application Support/Claude/claude-code-sessions/<org>/<user>/local_*.json` (`cliSessionId`, `sessionId`, `cwd`, `originCwd`, `branch`, `lastActivityAt`, `model`, `title`, `isArchived`, `postTurnSummary`). Cowork transcripts: `~/Library/Application Support/Claude/local-agent-mode-sessions/**/*.jsonl` | `claude --desktop --resume <id>` handoff to Desktop UI; shared JSONL transcripts indexed identically to CLI | Strictly allowlist `.json` and `.jsonl`; never access `.key`, `Cookies`, or Electron cache files. |
| **OpenCode (`v2.x`)** | Local CLI/server state | `opencode run --format json`, `opencode acp`, `opencode session list`, `--session` attach | Supports both CLI JSON execution and ACP server mode. |
| **Gemini CLI / ACP Generic** | `~/.gemini/tmp/*/chats/*.json` | `gemini --acp` / declarative YAML manifest (`drivers/manifests/gemini-cli.yaml`) | Zero-code onboarding via Level 1 declarative manifest. |

## 2. Two-Tier Zero-Daemon Runtime Architecture

LAP intentionally avoids a global background daemon:

- **Tier 1 — Peer-Owned `.sock` Unix Domain Sockets (`core-go/internal/runtime/peer_host.go`)**:
  - Every managed session creates a `0600` UDS socket (`$XDG_RUNTIME_DIR/lap/<safe-uri>.sock` on Linux, `$TMPDIR/lap-<uid>/<safe-uri>.sock` on macOS) speaking newline-delimited JSON-RPC 2.0.
  - Supports `turn.send`, `turn.steer` (with optimistic `expectedTurnId` guard), `turn.interrupt`, `message.push`, `status.get`, and `session.stop`.
  - When a session terminates, its socket is removed automatically; stale sockets are pruned lazily on `ls` / dial failure.
- **Tier 2 — SQLite WAL + FTS5 Control Plane (`core-go/internal/store/store.go`)**:
  - Single file at `~/.agents/lap/state.db` managed by `uptrace/bun` + `pressly/goose/v3` over pure-Go `modernc.org/sqlite` (zero CGO).
  - Stores `sessions`, `transcript_sources` (incremental `byte_offset` / `mtime_ms` cursors), `transcript_events` + `transcript_fts` (BM25 search via triggers), `messages` (offline mailbox), and `tasks` (atomic `blockedBy` claim board).
  - Emits bidirectional **OSC 7501** sequences (`core-go/internal/osc7501/`) for terminal substrates (Rex, cmux, tmux) without requiring terminal-specific coupling.

## 3. Subagent & Deterministic Workflow Patterns

Drawing from production multi-agent orchestration research (Subagents, Worktree GC, and deterministic control loops):

1. **Progressive Transcript Disclosure**:
   - `summary` -> `outline` -> `slice` (raw file byte-range reads via `raw_file`, `raw_offset`, `raw_len`) avoids flooding parent agent context windows.
2. **Worktree Garbage-Collection Contract (`core-go/internal/worktree/`)**:
   - Isolated tasks spawn on `lap/<id>` branches under `~/.agents/lap/worktrees/`.
   - On `stop --cleanup auto`, clean worktrees (no uncommitted changes and no new commits beyond `baseCommit`) are automatically removed along with their branch; dirty or committed worktrees are preserved and returned as a structured `worktreeArtifact` (`path`, `branch`, `baseCommit`, `changedFiles`, `commitsAhead`).
3. **Structured Output & Verification Gate Loops (`core-go/internal/workflow/`)**:
   - `outputSchema` validates JSON outputs (auto-retrying once with schema error feedback before returning `-32008`).
   - `gate` runs deterministic shell verification commands (e.g., `go test`, `pytest`) and feeds stderr back into bounded repair turns before returning `-32007`.
4. **Hybrid Declarative + Code-Driven Workflows**:
   - Simple fan-out (`agents workflow fanout`) and acyclic pipelines (`agents workflow run pipeline.yaml`) use CSV/JSON/YAML.
   - Complex branching, dynamic loops, and typed orchestration use zero-dependency SDKs (`sdk/python/lap_workflow.py` and `sdk/typescript/index.ts`) invoking the `agents` CLI directly.
