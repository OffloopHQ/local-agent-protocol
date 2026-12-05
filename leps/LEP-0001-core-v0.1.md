# LEP-0001: LAP v0.1 Core Architecture & Tier 1 Daemonless Runtime

- **Status**: Accepted (Draft Implementation)
- **Track**: Standards
- **Author(s)**: OffloopHQ
- **Created**: 2026-12-05

## Summary

Establishes LAP v0.1 as a vendor-neutral local agent-to-agent coordination protocol with a zero-global-daemon Tier 1 reference architecture (`agents` CLI), backed by `~/.agents/lap/state.db` (SQLite WAL + FTS5), Peer-Owned Unix Domain Sockets, bidirectional OSC 7501 status signaling, Terminal Substrate delegation (Rex / cmux / tmux), and layered harness drivers.

## Key Architectural Decisions

1. **Tier 1 Default**: No mandatory resident daemon. Peers register in `~/.agents/lap/state.db` and bind per-session `0600` Unix sockets in `$XDG_RUNTIME_DIR/lap/` or `$TMPDIR/lap-<uid>/`.
2. **Low-Intrusion Local Home**: Single isolated namespace `~/.agents/lap/` (overridable via `LAP_HOME`) with lazy creation (`agents init` creates only `state.db`), plus a version-synced Skill stub at `~/.agents/skills/agents/SKILL.md`.
3. **Spec-First Go -> Rust Path**: `spec/v0.1/` and `conformance/` form the language-agnostic contract so `core-go` can later be drop-in replaced by `core-rs`.
4. **First-Class Multi-Harness Support**: Phase 1 prioritizes Claude Code (CLI + Claude Desktop Code Tab & Cowork), OpenAI Codex (CLI + Codex/ChatGPT Desktop Local + Codex Cloud), OpenCode, and `acp-generic`.
5. **Dual Orchestration**: Shared protocol primitives support both LLM-driven dynamic orchestration (MCP/Skill) and code-driven / declarative workflows (`workflow.fanout`, `workflow.run`, `outputSchema`, deterministic `gate`).
