---
name: agents
description: Coordinate local coding agents across Claude Code, Codex (CLI & Desktop), Claude Desktop/Cowork, OpenCode, Google Antigravity (`agy`), and Gemini/ACP via the Local Agent Protocol (LAP) MCP server (`lap`) and CLI (`agents`). Use to discover and search all local sessions, progressively inspect transcripts and screenshots/artifacts, hand off context across harnesses, spawn worktree-isolated subagents, steer running turns over `.sock` UDS, or manage the shared task board. ALWAYS load this skill before coordinating local sessions.
metadata:
  lap-stub: "3"
---

## Prefer `lap` MCP Tools First (CLI Fallback)

When the `lap` MCP server is connected, **call its MCP tools directly** instead of running shell commands:

- **Discover sessions** (compact Markdown by default; zero-arg `agents_list({})` pins active sessions first + recent history):
  `agents_list({since: "7d", limit: 25})` or `agents_list({activeOnly: true})` — pass `noSync: true` on rapid follow-ups or `cursor` to paginate.
- **Cross-harness FTS5 search** (auto-sanitizes `/`, `-`, `:`, `.`; deduplicates per session):
  `sessions_search({query: "lap/agents_list", driver, cwd, since: "7d", limit: 15})`
- **Progressive transcript, batch & multimodal media inspection**:
  - `session_read({sessionUri, view: "summary", maxChars: 2400})` (or `sessionUris: [...]` to batch-summarize up to 10 sessions)
  - `session_read({sessionUri, view: "outline", limit: 40})`
  - `session_read({sessionUri, view: "slice", turns: "1:8", maxChars: 6000})`
  - `session_read({sessionUri, view: "files", offset: 0, limit: 50})`
  - `session_read({sessionUri, view: "media", includeImages: true, maxImages: 2})` (returns inline `ImageContent` + `ResourceLink`s)
- **Cross-harness handoff & adoption**:
  `session_handoff({sessionUri, targetDriver: "codex", budget: 2500})`
  `session_adopt({sessionUri, onConflict: "fork", prompt: "..."})`
- **Subagent orchestration & declarative workflows**:
  `agent_spawn({driver: "codex", worktree: true, waitSec: 25, prompt: "Fix tests", gateCommand: "go test ./..."})`
  `agent_steer({sessionUri, expectedTurnId, message, strategy: "inject"})`
  `agent_interrupt`, `agent_send`, `agent_wait`, `agent_stop`, `workflow_run({filePath | specYaml})`
- **Peer mailbox & DAG task board**:
  `inbox_read({sessionUri, ack: true})`
  `task_board({action: "list" | "create" | "claim" | "update"})`

## CLI Fallback (when `lap` MCP is unavailable)

Before your first `agents` CLI command in a session, read the version-exact guide in full (do NOT pipe through `head` or `tail`):

```bash
agents skill
```

Quick CLI equivalents:
```bash
agents ls --all --since 7d --limit 30 --json
agents search "auth middleware" --json
agents inspect lap://antigravity/<id> --view summary --json
agents inspect lap://codex/<id> --view slice --turns 1:5 --json
agents handoff lap://claude-code/<id> --to codex --budget 2500 --json
agents spawn --driver codex --worktree --prompt "Fix tests" --json
agents steer lap://codex/<id> "Focus on OAuth refresh" --turn <turnId> --json
```

If `agents` is not in `PATH`, install it from `local-agent-protocol` with `make install` (installs to `~/.local/bin/agents`) and wire MCP + Skills with `agents setup --all`.
