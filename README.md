# Local Agent Protocol (`lap` / `agents`)

**One local MCP server and CLI to search sessions, inspect screenshots, hand off context, run parallel Git worktrees, and orchestrate workflows** across **Claude Code** (CLI, Desktop & Cowork), **OpenAI Codex** (CLI & Desktop), **Google Antigravity** (App 2.0, IDE & `agy` CLI), **OpenCode**, and **Gemini CLI** — with zero background daemon.

Full documentation: **https://local-agent-protocol.vercel.app**

---

## Recommended Setup: Connect via MCP

Install the single binary and register the local `lap` **MCP server** in Claude Code, OpenAI Codex, and Google Antigravity in two commands:

```bash
# 1. Install the binary (Homebrew on macOS & Linux)
brew install OffloopHQ/tap/agents

# Or via checksum-verified release shell script:
# curl -fsSL https://github.com/OffloopHQ/local-agent-protocol/releases/latest/download/install.sh | sh

# 2. Connect the local `lap` MCP server + Skill into Claude Code, Codex, and Antigravity
agents setup --all
```

Once connected, open **Claude Code**, **Codex**, or **Google Antigravity** and ask in plain English:

- *"Summarize everything I worked on across all coding agents over the last 7 days."*
- *"Search my Codex and Antigravity sessions for the OAuth refresh fix, and show me the summary and screenshots."*
- *"Hand off my latest Claude Code session to Codex in an isolated Git worktree and require `go test ./...` to pass."*

### Why `lap` MCP?

- **Token-efficient Markdown by default**: Read tools (`agents_list`, `sessions_search`, `session_read`, `session_handoff`) return compact structured Markdown with strict `maxChars` ceilings and cursor pagination (saving 60%+ tokens vs verbose JSON, with `format: "json"` available on demand).
- **Multimodal screenshot & artifact reads**: `session_read(view="media", includeImages=true)` returns native MCP `ImageContent` screenshots and `ResourceLink` artifacts from other agents' sessions.
- **Zero-popup `ReadOnlyHint` annotations**: Safe discovery, search, and read tools declare `readOnlyHint: true` and `idempotentHint: true`.
- **Actionable self-correction errors**: Structured `isError: true` hints tell the agent exactly how to narrow filters or retry — never crashing the stdio transport.
- **Built on the official Go MCP SDK** (`github.com/modelcontextprotocol/go-sdk/mcp`) with MCP Resources (`lap://{driver}/{id}`), Prompts (`weekly_recap`, `cross_agent_handoff`, `parallel_worktree_fix`), and `notifications/progress`.

## Supported Coding Agents

| Coding Agent | Driver ID | Surfaces Supported | Highlights |
| --- | --- | --- | --- |
| **Claude Code** | `claude-code`, `claude-cowork` | CLI, Desktop Code Tab, Cowork | MCP server + Skill, live & archived discovery, subscription-safe runs, handoffs, fork/reopen |
| **OpenAI Codex** | `codex` | CLI, ChatGPT & Codex Desktop, Cloud | MCP server + Skill, read-only SQLite + JSONL discovery, worktree runs, structured JSON, [live steering](docs/codex-steering.md), idle queue/resume |
| **Google Antigravity** | `antigravity` (`agy`) | Antigravity 2.0 App, IDE, `agy` CLI | MCP server + Skill, read-only SQLite + `transcript.jsonl` + screenshot discovery, native `--json-schema`, `--resume` |
| **OpenCode** | `opencode` | Local CLI & desktop storage | Read-only session discovery & CLI execution |
| **Gemini CLI** | `gemini-cli` | Local chat history & headless runs | Read-only chat discovery & CLI execution |

## Companion CLI (for Terminal & Scripts)

Every capability is also available directly from the shell via `agents`:

```bash
agents doctor
agents ls --all --since 7d --limit 15
agents search "token refresh"
agents inspect lap://codex/<session-id> --view summary
agents handoff lap://claude-code/<session-id> --to codex --budget 2000
agents spawn --driver codex --worktree --gate "go test ./..." --prompt "Fix failing auth tests"
```

## Documentation

- **Documentation**: [Overview](https://local-agent-protocol.vercel.app/docs) · [Installation](https://local-agent-protocol.vercel.app/docs/installation) · [Quickstart](https://local-agent-protocol.vercel.app/docs/quickstart) · [Architecture](https://local-agent-protocol.vercel.app/docs/architecture) · [Design Patterns](https://local-agent-protocol.vercel.app/docs/design-patterns) · [Local Security](https://local-agent-protocol.vercel.app/docs/security)
- **Guides & Reference**: [MCP Server & Tools](https://local-agent-protocol.vercel.app/docs/mcp) · [Sessions & Search](https://local-agent-protocol.vercel.app/docs/sessions-and-search) · [Handoffs](https://local-agent-protocol.vercel.app/docs/handoffs) · [Worktrees & Gates](https://local-agent-protocol.vercel.app/docs/subagents-and-worktrees) · [Steering & Task Boards](https://local-agent-protocol.vercel.app/docs/steering-and-handoff) · [Workflows](https://local-agent-protocol.vercel.app/docs/workflows) · [CLI](https://local-agent-protocol.vercel.app/docs/cli) · [Python & TS SDKs](https://local-agent-protocol.vercel.app/docs/sdks)
- **Specification (v0.1)**: [Overview](https://local-agent-protocol.vercel.app/docs/specification) · [Base Protocol & Transports](https://local-agent-protocol.vercel.app/docs/specification/base-protocol) · [Lifecycle & Liveness](https://local-agent-protocol.vercel.app/docs/specification/lifecycle) · [Runtime Methods](https://local-agent-protocol.vercel.app/docs/specification/runtime-methods) · [Workspaces & Gates](https://local-agent-protocol.vercel.app/docs/specification/workspaces-and-gates) · [Data & Error Codes](https://local-agent-protocol.vercel.app/docs/specification/data-and-errors)
- **Extensions**: [Overview](https://local-agent-protocol.vercel.app/docs/extensions) · [Built-In Drivers](https://local-agent-protocol.vercel.app/docs/extensions/drivers) · [Multimodal Media](https://local-agent-protocol.vercel.app/docs/extensions/multimodal) · [Tasks & Hooks](https://local-agent-protocol.vercel.app/docs/extensions/tasks-and-hooks) · [Terminal OSC 7501](https://local-agent-protocol.vercel.app/docs/extensions/terminal-osc7501) · [Custom Drivers](https://local-agent-protocol.vercel.app/docs/extensions/custom-drivers)

## License

Apache-2.0 — see [LICENSE](LICENSE).
