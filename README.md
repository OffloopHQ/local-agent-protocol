# Local Agent Protocol (LAP)

**Local Agent Protocol (LAP)** is an open, vendor-neutral protocol and driver ecosystem for **local agent-to-agent coordination** across heterogeneous coding harnesses (Claude Code, OpenAI Codex, OpenCode, Gemini CLI, and any ACP-compatible harness).

The reference CLI is **`agents`** — zero global daemon by default, backed by a single `~/.agents/lap/` namespace, SQLite WAL + FTS5, Peer-Owned Unix Domain Sockets, bidirectional **OSC 7501** status signaling, and optional **Terminal Substrates** (Rex, cmux, tmux).

## Why LAP?

| Protocol | Direction | Role |
| --- | --- | --- |
| **MCP** | Vertical (`Agent -> Tool`) | Connects an agent to external tools and data sources. LAP exposes a lean MCP server (`agents mcp`) so any harness can call LAP with zero source changes. |
| **ACP** | Vertical (`Editor -> Agent`) | Standardizes IDE-to-agent subprocess control. LAP reuses ACP via its built-in `acp-generic` driver. |
| **A2A** | Horizontal (`Remote Agent <-> Remote Agent`) | Cloud/enterprise cross-network handoffs over HTTP. |
| **LAP** | Horizontal (`Local Harness <-> Local Harness`) | Single-machine peer messaging, optimistic-locked mid-turn steering, worktree-isolated subagents, dynamic workflows, and unified cross-harness session search. |

## Quickstart

```bash
# One-line install from GitHub Releases (SHA-256 verified, atomic install to ~/.local/bin/agents)
curl -fsSL https://raw.githubusercontent.com/OffloopHQ/local-agent-protocol/main/scripts/install.sh | sh

# Or build & install from source
make install

# Interactive TTY onboarding wizard (Charm Huh) or one-command setup for Skill + Claude/Codex MCP
agents setup
agents setup --all

# Inspect installed local harnesses, terminal substrates, and capabilities
agents doctor
agents doctor --output json

# Check for or apply updates (go-selfupdate + checksums.txt)
agents update --check
```

## Repository Structure

```text
local-agent-protocol/
├── spec/v0.1/          # Language-agnostic source of truth (SPEC.md, schema.json, methods.json, migrations/)
├── leps/               # LAP Enhancement Proposals (inspired by MCP SEPs)
├── core-go/            # Phase 1–2 Go reference implementation producing the `agents` CLI
├── drivers/manifests/  # Level 1 declarative ACP driver manifests (zero-code harness onboarding)
├── sdk/                # Zero-dependency Python & TypeScript Workflow SDKs
├── conformance/        # Language-agnostic 16-check black-box test suite (Go -> Rust drop-in gate)
├── docs/               # Cross-harness research, architecture reference & engineering lessons log
├── AGENTS.md           # Repository invariants and agent contributor handbook
└── website/            # Fumadocs documentation site
```

## Go -> Rust Evolution

LAP is strictly **Spec-First**: `spec/v0.1/` defines the wire schema, RPC catalog, and SQLite DDL, while `conformance/run.py` verifies any `agents` binary strictly as a black box. Phase 1–2 iterate rapidly in pure Go (`modernc.org/sqlite`, zero CGO). Once `spec/` reaches v1.0, a Rust implementation (`core-rs/`) can drop-in replace the binary with 100% compatibility across `~/.agents/lap/state.db`, Peer sockets, MCP configs, and external drivers.

## License

Apache-2.0. See [LICENSE](LICENSE).
