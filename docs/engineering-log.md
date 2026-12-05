# Engineering Log & Lessons Learned

This log tracks Milestone delivery, real-workstation verification results, and concrete engineering lessons discovered while building LAP v0.1.

## Delivery Timeline

| Milestone | Scope | Key Commits | Status |
| --- | --- | --- | --- |
| **M0 — Spec-First Scaffold** | `spec/v0.1/` (`SPEC.md`, `schema.json`, `methods.json`, `0001_init.sql`), `LEP-0001`, Go CLI skeleton (`doctor`, `api`, `init`, `mcp`), 9-check conformance, Fumadocs site, GitHub CI | `b901ce7` | Shipped |
| **M1 — Read-Only Indexer & Handoff** | Codex SQLite (`mode=ro`) + JSONL incremental cursor, Claude CLI + Desktop Code Tab + Cowork + live `claude agents`, Gemini CLI chats, FTS5 search, 3-tier `inspect`, `handoff` | `e5ca00d` | Shipped |
| **M2 — `.sock` Peer UDS & Steering** | Per-session `0600` `.sock` PeerHost, `expectedTurnId` optimistic steering, `maxDepth`/`callStack` `-32005`, OSC 7501, `hook-check`, `adopt`, `codex`/`claude`/`opencode`/`acp`/`mock` runtimes | `e5ca00d` | Shipped |
| **M3 — Worktrees, Workflows & SDKs** | Git worktree auto-prune/dirty-preserve, JSON Schema + Verification Gate loops, CSV/JSON fan-out, YAML topological DAG, Python & TypeScript SDKs, 16-check conformance | `e5ca00d` | Shipped |
| **M3.1 — Workstation-Scale Hardening & Live Verification** | Transactional `InsertTranscriptEventsBatch`, default `MaxFilesPerDriver=50` / `MaxSQLiteThreads=250` + `--full`, real `claude agents --json --all` & Desktop JSON alignment, live workstation benchmark & docs | Current | Verified |

---

## Real-Workstation Verification Benchmark (macOS, Isolated `LAP_HOME`)

Verified against a real developer workstation containing **8,652 Codex threads** (`~/.codex/state_5.sqlite`, 37 MB + 245 session JSONLs), **13,811 Claude Code project JSONLs**, **Claude Desktop Code Tab & Cowork directories**, and **live interactive sessions**, with `LAP_HOME` pointed to a temporary directory so `~/.agents/`, `~/.codex/`, and `~/.claude/` remained untouched:

| Check | Measured Result | Notes |
| --- | --- | --- |
| Cold real-host `agents sync --json` | **6.60 s** | 154 sources scanned, 316 sessions upserted, **16,556 transcript events indexed**, **0 warnings** |
| Warm incremental `agents sync --json` | **0.90 s** | **`eventsIndexed: 0`**, **0 warnings** (verified byte-offset cursor idempotency) |
| Active session listing (`agents ls --no-sync`) | **14.6 ms** | Accurately surfaced **4 live `attached`/`idle` sessions** (3 live Claude Code + 1 live Codex) |
| Full indexed listing (`agents ls --all --no-sync`) | **17.0 ms** | 316 sessions across `codex`, `claude-code` (CLI + Desktop), and `claude-cowork` |
| FTS5 transcript search (`agents search`) | **17.8 ms** | Ranked BM25 hits across real indexed sessions |
| Progressive `inspect` (`summary` / `outline` / `slice`) | **13.7 – 18.3 ms** | Byte-range raw slicing verified on both real Codex and real Claude sessions |
| Cross-harness `handoff` (`--budget 2000`) | **154 – 282 ms** | Includes live `git diff --stat` and `touchedFiles` synthesis |
| Detached `.sock` Peer UDS steering | **42.3 ms spawn / 13.8 ms steer** | Verified `0600` socket permissions, `accepted_in_turn` mid-turn, `rejected_turn_ended` post-turn, clean `.sock` removal on `stop` |
| Python Workflow SDK (`sdk/python/lap_workflow.py`) | **17.6 ms** | Verified `await agent(..., schema=...)` returning validated structured dict |

---

## Concrete Engineering Lessons & Pitfalls Solved

### 1. Developer Workstations Have 20k+ Historical Sessions — Unbounded Syncs Stall
- **Symptom**: Real workstations accumulate thousands of historical Codex SQLite rows (`8,652+`) and Claude JSONL files (`13,811+`). Scanning every file with individual autocommit SQLite inserts turns a quick `agents ls` into a multi-minute operation.
- **Fix**: Default `SyncOptions` to newest-first caps (`MaxFilesPerDriver = 50`, `MaxSQLiteThreads = 250` ordered by `COALESCE(updated_at_ms, updated_at, 0) DESC`), provide `agents sync --full` / `--max-files` for explicit historical backfill, and batch transcript inserts inside a single SQLite transaction (`InsertTranscriptEventsBatch`, chunked by 50 rows to stay safely below SQLite's bind-parameter limit).

### 2. Real `claude agents --json --all` Schema Differs Subtlety from Naive Assumptions
- **Symptom**: `claude agents --json --all` returns a top-level JSON array where active interactive sessions carry `"status": "idle"` and `"startedAt"` (not `"updatedAt"`), while completed historical background sessions carry `"status": null`.
- **Fix**: Parse `startedAt`/`started_at` in the timestamp fallback chain, record `kind` (`interactive`/`background`) in `capabilities_json`, and map empty/`null` status to `observed`/`stopped` instead of forcing `attached`/`idle`.

### 3. `PeerHost.Stop` Must Not Clobber DB-Side `CapabilitiesJSON`
- **Symptom**: When `agents spawn --worktree` attached `worktree` metadata to SQLite `capabilities_json` after `StartHostedSession`, `defer mgr.CloseAll(...)` called `PeerHost.Stop`, which persisted its stale in-memory `h.session` struct and wiped out `worktree` metadata — breaking clean-worktree auto-pruning on `agents stop`.
- **Fix**: Before `PeerHost.Stop` executes `UpsertSession`, refresh `CapabilitiesJSON` from the current DB row when non-empty.

### 4. Detached Background `.sock` Spawn Needs Live `activeTurnId` Before Returning
- **Symptom**: `agents spawn --bg --prompt "..."` spawns a detached `__internal serve-session` subprocess; callers immediately need the active `turnId` to call `agents steer --turn <turnId>` without polling.
- **Fix**: Inside `__internal serve-session`, once the background turn starts and the `.sock` listener is bound, query `status.get` over the `.sock` UDS before writing the readiness JSON file.

### 5. MCP Stdio Clients Must Not Close Stdin Before Response Flush
- **Symptom**: Sending `initialize` + `tools/list` via `subprocess.run(input=...)` closes stdin immediately, causing `modelcontextprotocol/go-sdk` to cancel the session context before flushing the `tools/list` response.
- **Fix**: In `conformance/run.py`, use `subprocess.Popen` with sequential request/response framing (`initialize` -> read line -> `notifications/initialized` + `tools/list` -> read line -> close stdin).

### 6. `uptrace/bun` v1.3 Separate Dialect Module & Strict `int64` `Limit()`
- **Symptom**: `sqlitedialect` lives in its own Go module (`github.com/uptrace/bun/dialect/sqlitedialect`), and Bun v1.3 changed `SelectQuery.Limit(...)` to take `int64` rather than `int`.
- **Fix**: Pin both modules explicitly in `go.mod` over pure-Go `modernc.org/sqlite` (zero CGO) and cast limits via `Limit(int64(limit))`.

### 7. Fumadocs 15 + `fumadocs-mdx` 11 Compatibility & `pnpm` v11 `allowBuilds`
- **Symptom**: `pnpm` v11 blocks `esbuild` postinstall scripts by default, and `fumadocs-core@15.8.5` expects `source.files` as an array whereas `fumadocs-mdx@11.10.1` returns a function.
- **Fix**: Add `website/pnpm-workspace.yaml` with `allowBuilds: { esbuild: true, sharp: true }`, and unwrap `typeof files === "function" ? files() : files` in `website/src/lib/source.ts`.

### 8. Zero-Intrusion Coexistence with Vendor Harnesses
- **Rule**: Never acquire write locks on vendor SQLite databases or read vendor key files. Always open Codex `state_*.sqlite` with `mode=ro&_pragma=busy_timeout(3000)` and strictly allowlist `.json`/`.jsonl` when scanning Claude directories.
