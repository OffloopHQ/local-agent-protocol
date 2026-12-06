# Local Agent Protocol (`local-agent-protocol`) — Agent Handbook

This repository hosts the **Local Agent Protocol (LAP)** specification (`spec/v0.1/`), Go reference CLI (`agents`), declarative driver manifests, Workflow SDKs, language-agnostic conformance suite, and Fumadocs documentation site.

## Repository Map

| Directory | Role |
| --- | --- |
| `spec/v0.1/` | Language-agnostic source of truth (`SPEC.md`, `schema.json`, `methods.json`, `migrations/0001_init.sql`). Edit here first; Go embeds these files via `spec/embed.go`. |
| `leps/` | LAP Enhancement Proposals (`LEP-0001-core-v0.1.md`, template in `LEP-0000-template.md`). |
| `core-go/` | Pure-Go reference implementation (`uptrace/bun` + `modernc.org/sqlite` zero-CGO + `pressly/goose/v3` + `spf13/cobra` + `modelcontextprotocol/go-sdk`) producing `bin/agents`. |
| `drivers/manifests/` | Level 1 declarative YAML manifests for ACP-compatible harnesses (`gemini-cli.yaml`, `opencode.yaml`). |
| `sdk/` | Zero-dependency code-driven Workflow SDKs (`sdk/python/lap_workflow.py`, `sdk/typescript/index.ts`). |
| `conformance/` | Black-box 25-check protocol conformance suite (`conformance/run.py`) that validates any `agents` binary (Go today, Rust drop-in later). |
| `verification/telic/` | LAP-owned Telic behavioral verification (`telic.yaml`, `lap_followup_oracle.py`, `lap_followup_candidate.py`, `run.py`, `test_telic_verification.py`) probing candidate `agents` binaries in isolated `LAP_HOME`. |
| `docs/` | Persistent cross-harness research (`research-and-architecture.md`) and chronological engineering log & pitfalls (`engineering-log.md`). |
| `website/` | Fumadocs (`Next.js 15` + `fumadocs-core` + `fumadocs-mdx`) documentation site. |

## Non-Negotiable Architecture & Safety Invariants

1. **Zero Global Resident Daemon (Tier 1 + Tier 2 Hybrid)**:
   - Active managed sessions own their own per-session `0600` Unix Domain Socket (`.sock`) in `$XDG_RUNTIME_DIR/lap/` (Linux) or `$TMPDIR/lap-<uid>/` (macOS) via `core-go/internal/runtime/peer_host.go`.
   - Durable registry, mailbox, task board, and FTS5 transcript index live in `~/.agents/lap/state.db` (overridable via `LAP_HOME`) using SQLite WAL mode with `busy_timeout(5000)`.
   - Never introduce a global background daemon requirement for core CLI or MCP commands.
2. **Strict Non-Intrusion Against Vendor Harnesses**:
   - Open `~/.codex/state_*.sqlite` strictly read-only (`file:<path>?mode=ro&_pragma=busy_timeout(3000)`). Never write to `~/.codex/`, `~/.claude/`, or `~/Library/Application Support/Claude/`.
   - Never read or log `~/.claude/daemon/*.key`, `~/.claude/sessions/*.key`, or any credential/cookie files. Only allowlisted `.json` and `.jsonl` session/transcript files may be scanned.
   - Keep `~/.agents/lap/` lazy: tests and verification scripts must always isolate via `LAP_HOME=$(mktemp -d)` so the user's real `~/.agents/` is untouched.
3. **Deterministic Control Plane Guarantees**:
   - `turn.steer` enforces optimistic concurrency via `expectedTurnId` (`accepted_in_turn` vs `rejected_turn_ended` / `-32004`).
   - `session.spawn` enforces recursion depth (`maxDepth`) and cycle (`callStack`) guards (`-32005`).
   - `agents stop --cleanup auto` auto-prunes clean `lap/*` Git worktrees and preserves dirty/committed worktrees, returning a structured `worktreeArtifact`.
   - `PeerHost.Stop` must preserve DB-side `capabilities_json` (such as attached `worktree` metadata) when persisting final stopped status.
4. **Workstation-Scale Indexing Performance**:
   - Real developer machines accumulate tens of thousands of historical Codex/Claude JSONL files. Keep default sync bounded (`MaxFilesPerDriver=50`, `MaxSQLiteThreads=250`, newest-first by `mtime`/`updated_at_ms`), expose `--full` / `--max-files` for explicit backfill, and batch transcript inserts inside SQLite transactions (`InsertTranscriptEventsBatch`).

## Standard Verification Commands

```bash
# 1. Full Go unit & race tests (pure Go, zero CGO)
go test -race ./...

# 2. Build binary and run 16-check black-box conformance suite
make conformance

# 3. Build Fumadocs documentation site
pnpm --dir website build

# 4. Diff hygiene
git diff --check
```

## Documentation Discipline

- Keep `docs/engineering-log.md` updated whenever a milestone lands, a real-workstation benchmark is run, or a non-obvious integration pitfall is resolved.
- Never commit private user prompts, local customer paths, tokens, or `.pyc` / `bin/` / `website/.next/` build artifacts.
