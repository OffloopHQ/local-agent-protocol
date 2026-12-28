# Engineering Log & Lessons Learned

This log tracks Milestone delivery, real-workstation verification results, and concrete engineering lessons discovered while building LAP v0.1.

## 2026-12-28 — Lossless Schema v9 Transcript Compression, Ref Dedup & Contentless FTS (`feat/storage-compression-a`)

- **Schema v9 normalized storage & zero-FTS-write Zstd compaction (`0009_transcript_compression.sql`, `store/transcript_storage.go`, `cli/compact.go`)**:
  - Deduplicated repeated `session_uri` and `raw_file` strings into `transcript_session_refs` and `transcript_path_refs` (preserving multi-path sessions), added row-level `snippet_codec` (`0=plain`, `1=zstd`) and `snippet_blob`, and kept `v4..v8` strictly read-only compatible (`ReaderDBModeROCompat`) in `OpenForReader`.
  - New databases enable `PRAGMA auto_vacuum=INCREMENTAL` before table creation. Legacy databases upgraded via `store.Open` stay `auto_vacuum=none` until an explicit unbounded maintenance run (`agents compact --enable-incremental-vacuum` or `--full-vacuum`, both rejected when `--budget > 0`).
  - Added resumable batched compaction (`CompactTranscriptSnippets` / `agents compact`) keeping the newest 5,000 events (`id DESC`) plaintext and compressing eligible cold rows (`>=200` chars, `>=512` bytes, `>32` bytes net savings) with pure-Go Zstd (`klauspost/compress/zstd`, `fast` or `default` profile) using CAS on `(snippet_codec=0, text_snippet)` so concurrent Codex upgrades are never overwritten. Persisted scan cursor (`transcript_storage_meta`) advances past skipped rows and resets to `0` on sweep completion.
  - Added lazy summary decoding (`summary.go`): `InspectTranscriptWithOpts(View: "summary")` reads metadata columns without `snippet_blob` and decodes at most the first non-empty `user` row and last non-empty `assistant` row.
  - Aligned v9 literal fallback (`searchTranscriptsLiteralFallback`) bit-for-bit with v8 SQLite ASCII `LOWER()` semantics and the pre-dedup `max(limit*4, 40)` cutoff across hot plaintext, mixed, cold compressed, and `ro_compat` databases.

- **Operational safeguards & pitfalls learned**:
  - **Decompress before rollback**: Migration `0009` `-- +goose Down` guards against data loss by aborting cleanly whenever any row has `snippet_codec != 0`, leaving v9 intact. To downgrade v9 -> v8, run `DecompressAllTranscriptSnippets` (`agents compact --decompress-all`) first; it uses old-blob CAS so concurrent updates are never clobbered.
  - **Contentless FTS5 maintenance & verification**: `transcript_fts` uses `content='', contentless_delete=1` and is maintained explicitly by `Store` across inserts, CAS updates (`codex_transcript.go`), reattribution, and retention pruning (zero FTS writes during compaction; cold deletes require no decompression). Because SQLite's built-in `integrity-check` alone does not detect mismatched terms in a contentless table, `VerifyTranscriptFTSConsistency` runs structural integrity outside the read-only snapshot (skipped with `structuralChecked: false` on `query_only` handles so no write lock is held during streaming checks), checks missing/orphan rowids against `transcript_fts_docsize`, and streams exact per-column `docsize` + complete ordered token phrases. `agents compact --dry-run` and `--verify-fts` probe read-only first so pre-v9 DBs are never migrated, and `--verify-fts` exits non-zero in both text and JSON modes on mismatch.
  - **Budgeted compaction & lock-wait cap**: Under a finite `--budget`, `CompactTranscriptSnippets` pins a single `*sql.Conn` and caps `PRAGMA busy_timeout` to the remaining budget (avoiding short per-tx context cancellation that causes `database/sql` to discard the connection and re-run DSN `journal_mode=WAL` under the default 10s `busy_timeout`), preserves the previous batch cursor on `SQLITE_BUSY`, skips redundant `0 -> 0` cursor writes on small/no-candidate databases, bounds `incremental_vacuum` page counts, and uses non-blocking `PRAGMA wal_checkpoint(PASSIVE)` instead of `TRUNCATE`.

- **Real-workstation verification (macOS, isolated database copies; host stores untouched)**:
  - **Disk footprint (distinguishing `incremental_vacuum` vs full `VACUUM`)**:
    - *Sample 1 (fresh multi-provider sync, 67,812 events)*: `v8` VACUUM baseline **156.27 MiB** -> `v9` normalized plaintext **142.34 MiB** -> `zstd fast` in-place compaction (29,520 rows, 840 ms) + `incremental_vacuum` **118.69 MiB (−24.0%)** vs full `VACUUM` **97.76 MiB (−37.4%)** (`zstd default`: **117.61 MiB (−24.7%)** incremental vs **95.94 MiB (−38.6%)** full `VACUUM`).
    - *Sample 2 (historical v4 database upgraded to v9, 172,514 events / 682 sessions)*: **363.87 MiB -> 212.71 MiB (−41.5%)** after migration (7.36 s) and `zstd fast` compaction + one-time `--enable-incremental-vacuum` full `VACUUM` (2.56 s, `auto_vacuum=incremental`).
    - *CLI smoke on an isolated v8 copy (48,295 events, 109 MiB)*: `--dry-run` exited 1 without migrating v8; upgrade + compaction + `--enable-incremental-vacuum` reduced it to **65.6 MiB (−40%, 699 ms)**; `--verify-fts --json` exited 0 on healthy data, exited 1 with `mismatchedRows: 1` after single-row corruption, and returned to exit 0 after `--rebuild-fts` (2.03 s).
  - **Restoration vs FTS verification scope**:
    - *Row-by-row restoration*: verified **100% of all 172,514 events across 682 sessions** in Sample 2 against the original v4 `ro_compat` database with **0 diffs**, plus exact FTS, hot/cold literal, and lazy summary parity on both Sample 1 and Sample 2.
    - *FTS consistency check*: on both large workstation samples, `VerifyTranscriptFTSConsistency` ran full structural + full missing/orphan rowid checks plus **sampled (`sample=1000`)** exact `(term, doc, col, offset)` and `docsize` content verification (~12–13.7 s); full un-sampled verification (`--verify-sample 0`) and injected fault cases (missing, orphan, tail-term swap, inverted phrase, frequency shift) are covered in `go test -race`.
  - **Apples-to-apples read-only latency (Sample 1, 67,812 events; 20 runs `Store`, 10 runs `pkg/reader`, P50 / P95 ms)**:

| Query Path | `v8` Plaintext (SQL) | `v9` Zstd `fast` | `v9` Zstd `default` |
| --- | ---: | ---: | ---: |
| FTS5 + 160-row hydration | 22.85 / 31.67 | 17.19 / 17.82 | 19.64 / 23.57 |
| FTS5 + 480-row hydration | 28.20 / 37.92 | 23.11 / 23.81 | 26.27 / 28.81 |
| Unfiltered hot-5k CJK literal | 20.91 / 25.06 | 20.03 / 20.44 | 22.93 / 29.09 |
| Filtered cold-5k literal (driver) | 284.85 / 426.37 | 66.53 / 70.23 | 63.84 / 79.83 |
| Filtered cold-5k literal (cwd) | 171.73 / 188.84 | 50.05 / 62.06 | 47.92 / 54.60 |
| Cold session page (100 rows) | 0.17 / 0.20 | 0.35 / 0.40 | 0.35 / 0.42 |
| Cold session `summary` (~10k events, lazy decode) | 11.65 / 12.38 | 10.87 / 12.16 | 9.24 / 10.02 |
| `pkg/reader.Search` (end-to-end RO) | 57.56 / 60.50 | 47.16 / 60.55 | 54.82 / 59.74 |
| `pkg/reader.Read` (end-to-end RO) | 6.88 / 7.19 | 5.02 / 7.44 | 5.61 / 8.28 |

  - *Sample 2 (172,514 events, 15 runs, P50 / P95 ms)*: `fts480` 54.7/56.6 -> 46.3/47.6, cold `summary` (~9.7k events) 12.3/13.4 -> 9.6/10.0, driver-filtered cold literal 978.6/1149.7 -> 34.8/37.0.
  - *Suite checks*: `go test -race -p 2 ./...`, `make conformance` (25/25), `python3 verification/telic/test_telic_verification.py` (6 tests, 1 skipped; `lap_followup_oracle.py` updated for v9 ref joins), and `git diff --check` all passed.

## 2026-12-25 — Codex Tool-Call Text, Oversized Compacted Records & In-Place Index Upgrade (v0.1.21)

- **Codex custom tool calls and array outputs are searchable (#8)**: The parser reads `custom_tool_call.input` and array-shaped tool outputs (allowlisted text parts only). Rows from older versions are repaired in place per source, guarded by a compare-and-swap on the cursor, with no schema migration. Forked-subagent rollouts indexed under the parent session are moved to their own session.
- **Oversized `compacted` lines no longer stop a transcript (#9)**: Sync, paged read, full read, and fallback search share one JSONL scanner that skips strictly verified top-level `compacted` records up to 16 MiB. Other oversized records are still refused.
- **Directory watermark**: One bad file must not hold back every other session. Identity mismatches and fork rollouts that cannot be parsed as they stand are refused per file with a warning and retried later; only cancellation, I/O, and SQLite failures hold `codex:jsonl:dirwatermark`.
- **Known limit**: Legacy rows that were already duplicated are skipped with a warning and still cannot be hydrated, as before.

## 2026-12-24 — DeepSeek Harness (`dsh`) Driver, Pure-Go Zstd Indexer, Headless Runtime & Setup (v0.1.20)

- **DeepSeek Harness First-Class Driver (`deepseek-harness`, aliases `dsh` / `deepseek`)**: Added full presence detection (`driver/deepseek_harness.go`), declarative ACP manifest (`drivers/manifests/deepseek-harness.yaml`), schema enum registration (`spec/v0.1/schema.json` + `validate/validate.go`), and delivery readiness reporting (`cli/doctor_readiness.go`).
- **Pure-Go Zstandard Session Indexer & Kernel Lock Truth (`indexer/deepseek_harness_sync.go`, `dsh_lock_*.go`)**: Added zero-CGO streaming decompression (`klauspost/compress/zstd`) for `~/.dsh/sessions/*/*/session.v*.jsonl.zstd`, legacy `session.jsonl.zstd`, and uncompressed `session*.jsonl`, plus allowlisted `storages/session_projcache` and `storages/workspace.json` metadata discovery, non-blocking POSIX `flock` probes on `session.lock` (`running` / `idle` / `stopped`), `FastDiscoverRecentSessions`, `RefreshSession`, `LoadTranscriptEventsFromDisk`, and `.zstd` guards in `readRawSlice`. Strictly excludes `.credentials.yaml`, `.env*`, and browser cookies.
- **Headless Runtime, Adopt & Turn Probe (`runtime/deepseek_harness_runtime.go`, `engine/turn_probe.go`)**: Executes managed and resumed turns via `dsh --profile headless --json [--session-id <id>] --approval-policy never`, capturing native session bindings, lossless `final` output, and structured `outputSchema` JSON. Added `parseDeepSeekHarnessTranscript` (auto-detecting Zstd magic bytes) for `agent_wait` / watch subscriptions and `DSH_SESSION_ID` / MCP client caller inference.
- **One-Command Setup (`agents setup --deepseek-harness`)**: Idempotently merges a `@deepseek-ai/dsh-mcp-manager/server` (`id: mcp-server-lap`, `serverName: lap`) row into existing DeepSeek Harness profile `cordis.patch.yml` files via `yaml.Node` AST preservation (keeping existing entries, comments, and `!!js` tags intact) alongside `~/.agents/skills/agents/SKILL.md` (discovered natively by `dsh-skill-filesystem`).

## 2026-12-15 — Claude Desktop & CLI Live Peer Push, Persistent Stream-JSON Runtime & Targeted Broker Notifications (v0.1.19)

- **Proactive Claude Desktop & CLI Idle Wakeup (`claude_peer_push`)**: LAP now drives official `claude mcp serve` (`SendMessage` / `ListAgents` over standard MCP stdio, pooled lazily with idle auto-reap and zero `.key` access) to wake idle `Claude.app` Code Tabs and Claude Code CLI sessions directly (`deliveryActual: "claude_peer_push"`, `wakeupTriggered: true`, `recipientRead: false` until `mode: "ack"`). `ListAgents` `[ref]` disambiguation handles duplicate session names deterministically, and live Desktop Tabs support `mode="turn"` (with `fsnotify` JSONL delta tailing) and mid-turn `mode="steer"`.
- **Persistent Bidirectional `stream-json` Runtime & `surface="desktop"` Spawn**: `ClaudeBackend` now runs a resident `--output-format stream-json --verbose --input-format stream-json` process across turns (registering `~/.claude/sessions/<pid>.json`, `peerProtocol: 1`, and avoiding `claude --bg` untrusted-workspace prompts) with mid-turn steering (`SupportsInTurnSteer() == true`), plus optional `surface: "desktop"` (`--surface desktop`) PTY-wrapped `claude --desktop --resume <uuid>` handoff into `Claude.app`.
- **Claude Cowork `local_<uuid>/audit.jsonl` & `local_<uuid>` Selector Resolution**: Fixed Cowork `audit.jsonl` indexing to bind canonical `cliSessionId` + `desktopSessionId` (`local_<uuid>`) rather than `"audit"`, pruned non-session directories (`skills-plugin`, `rpm`, `fonts`, `outputs`), and added `local_<uuid>` selector resolution in `Store.GetSession` without polluting `idx_sessions_native_bound`.
- **Targeted `notifications/claude/channel` Routing on Shared UDS MCP Broker**: `NotificationHub` now tracks per-connection MCP handshake identity (`initialize` and `2026-07-28` `server/discover`) and forwarded `CallerEnv` + `PPID` (`~/.claude/sessions/<ppid>.json`), delivering `notifications/claude/channel` strictly to eligible matching Claude client connections rather than broadcasting across all broker clients.

## 2026-12-13 — Notification polling and hot reload (v0.1.17)

- A single read of two indexed high-water marks replaces the idle scan of recent unread bodies and the startup walk through lifecycle history. Migration 7 adds a partial index for older readers and an arrival sequence maintained by SQLite triggers, including writes from older processes. Acknowledgement removes the pending ID. The mailbox itself remains authoritative.
- The stdio parent owns notifications. Tool-only hot-reload children skip the poller. Pages use insertion sequence across timestamp collisions, delayed writes, and acknowledgement gaps. Empty webhook subscription sets skip per-event lookups. Active destinations are still resolved for each event to honor revocation.
- In a local synthetic database with 3,000 unread 1 KiB messages, two benchmark runs measured 601–638 µs and about 167 KB allocated to read 100 indexed bodies, versus 31–33 µs and about 1 KB for both heads. These are query microbenchmarks. A hot-reloaded parent still runs its original code until the client restarts it.
- Regression coverage includes upgrading an existing partial index, concurrent startup, same-time bursts, late timestamps, cancellation, emptying the queue, and old-client writes. An isolated old → new → old CLI smoke test retained access after migration.

## Delivery Timeline

| Milestone | Scope | Key Commits | Status |
| --- | --- | --- | --- |
| **M0 — Spec-First Scaffold** | `spec/v0.1/` (`SPEC.md`, `schema.json`, `methods.json`, `0001_init.sql`), `LEP-0001`, Go CLI skeleton (`doctor`, `api`, `init`, `mcp`), 9-check conformance, Fumadocs site, GitHub CI | `b901ce7` | Shipped |
| **M1 — Read-Only Indexer & Handoff** | Codex SQLite (`mode=ro`) + JSONL incremental cursor, Claude CLI + Desktop Code Tab + Cowork + live `claude agents`, Gemini CLI chats, FTS5 search, 3-tier `inspect`, `handoff` | `e5ca00d` | Shipped |
| **M2 — `.sock` Peer UDS & Steering** | Per-session `0600` `.sock` PeerHost, `expectedTurnId` optimistic steering, `maxDepth`/`callStack` `-32005`, OSC 7501, `hook-check`, `adopt`, `codex`/`claude`/`opencode`/`acp`/`mock` runtimes | `e5ca00d` | Shipped |
| **M3 — Worktrees, Workflows & SDKs** | Git worktree auto-prune/dirty-preserve, JSON Schema + Verification Gate loops, CSV/JSON fan-out, YAML topological DAG, Python & TypeScript SDKs, 16-check conformance | `e5ca00d` | Shipped |
| **M3.1 — Workstation-Scale Hardening & Live Verification** | Transactional `InsertTranscriptEventsBatch` & `UpsertSessionsBatch`, uncapped metadata discovery (Codex + Claude Desktop/Projects/Cowork + OpenCode) with `mtime` watermarks & lazy on-demand `EnsureSessionIndexed`, `playwriter`/`ego-lite` style `skills/agents/SKILL.md`, `agents skill` & `agents setup`, 17-check conformance | Current | Verified |

---

## Real-Workstation Verification Benchmark (macOS, Uncapped, Isolated `LAP_HOME`)

Verified against a real developer workstation containing **8,652 Codex threads** (`~/.codex/state_5.sqlite`, 37 MB + 245 session JSONLs), **13,811 Claude Code project JSONLs**, **64,722 Claude Desktop Code Tab `local_*.json` files**, **Claude Cowork**, **OpenCode (`opencode.db` + `storage/session`)**, and **live interactive sessions**, with `LAP_HOME` pointed to a temporary directory so host state remained untouched:

| Check | Measured Result | Notes |
| --- | --- | --- |
| Cold **uncapped** `agents sync --json` | **9.40 s** | **65,479 sources scanned**, **22,019 unique sessions discovered**, **16,566 transcript events indexed**, **0 warnings** |
| Warm incremental `agents sync --json` | **2.16 s** | Watermarks skip unchanged Desktop/Project files (`sources=111`), **`eventsIndexed: 0`**, **0 warnings** |
| Active sessions (`agents ls --no-sync`) | **41.4 ms** | **4 live `attached`/`idle` sessions** (`claude-code: 3`, `codex: 1`) |
| Top-level history (`agents ls --all --no-sync`) | **75.4 ms** | **3,514 top-level sessions** (`claude-code: 1,800`, `codex: 1,706`, `opencode: 7`, `claude-cowork: 1`) — subagents filtered out by default |
| Full history (`agents ls --all --include-subagents`) | **50.4 ms** | **22,019 total sessions** (`claude-code: 13,359`, `codex: 8,652`, `opencode: 7`, `claude-cowork: 1`) |
| Lazy on-demand `inspect` (older rank-#500 session) | **127.0 ms** | `EnsureSessionIndexed` indexes the target session's JSONL on the fly |
| FTS5 transcript search (`agents search`) | **17.8 ms** | Ranked BM25 hits across real indexed sessions |
| Detached `.sock` Peer UDS steering | **42.3 ms spawn / 13.8 ms steer** | Verified `0600` socket permissions, `accepted_in_turn` mid-turn, `rejected_turn_ended` post-turn, clean `.sock` removal on `stop` |
| Python Workflow SDK (`sdk/python/lap_workflow.py`) | **17.6 ms** | Verified `await agent(..., schema=...)` returning validated structured dict |
| Onboarding dry-run (`agents setup --dry-run --all`) | **17.6 ms** | Plans `state-db`, `agents-skill`, `claude-skill`, `claude-mcp`, `codex-mcp` |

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

### 9. `next/font/google` JetBrains Mono Lacks Box-Drawing Glyphs
- **Symptom**: ```` ```text ```` ASCII diagrams in the docs rendered with ragged edges and broken columns: Google's JetBrains Mono subsets (latin, latin-ext, cyrillic, greek, vietnamese) omit U+2190–21FF arrows and U+2500–25FF box drawing, so those glyphs fell back to the size-adjusted Arial fallback face.
- **Fix**: Ship `website/src/fonts/JetBrainsMono-Diagram.woff2` (a `pyftsubset` of the official JetBrains Mono 2.304 variable font limited to those two ranges, OFL) via `next/font/local` with a matching `unicode-range`, and put it first in `--font-mono`.


## 2026-12-06 — Real Go/MCP Stateful Telic Oracle & Worktree Maintenance Contract (`verification/telic/`)

- **Upgraded `verification/telic/lap_followup_oracle.py` & `telic.yaml`**: Expanded from 7 policy mutants / 8 reach states to **12 calibration mutants** (7 policy + 5 real binary protocol fault-injection shims) and **13 required reach states**, driving a real hermetic `agents` CLI and live `agents mcp` JSON-RPC 2.0 stdio server across watch subscription hints/coalescing, multi-turn `session_blocked`/`turn_quiescent` patrol, monotonic `events` + `ack` + post-`cancel` silence, upfront `canSendTurn=false` refusal, `.sock` mid-turn `steer` optimistic concurrency (`accepted_in_turn` vs `rejected_turn_ended`), clean/dirty `--worktree` stop cleanup, and read-only vendor directory non-intrusion (`CODEX_HOME`, `LAP_CLAUDE_HOME`, `0000` `.key` canary).
- **Added `verification/telic/maintain.telic.yaml` & `lap_repo_oracle.py`**: Pairs Telic's `worktree-agent` (`coding_agent.propose_patch` -> `on_scope_commit` `workspace.apply_patch`) with an independent LAP repository Oracle (`oracle.verify_lap_worktree`) enforcing protected-path anti-tamper guards, candidate Go build, live Go/MCP state-machine verification, `go test -race`, immutable baseline 25-check conformance, and contract verification.
- **macOS Pitfall Resolved**: Keep ephemeral per-probe `XDG_RUNTIME_DIR` paths short (`/tmp/lap-p-*/xr`) so `.sock` Unix Domain Socket paths never exceed macOS's 104-byte `UNIX_PATH_MAX` limit, and allow LAP's legitimate `sync.lock` / `migrate.lock` files alongside `state.db*` inside isolated `LAP_HOME`.

### 2026-12-06 — P2 Functional Maintenance Oracle Expansion (`verification/telic/`)
- Expanded `lap_followup_oracle.py`, `telic.yaml`, `lap_repo_oracle.py`, and `maintain.telic.yaml` from `12` -> `17` fail-closed calibration mutants and `13` -> `18` `min_reach` states (`6` -> `7` repo states incl. `repo.sdks_verified`), adding strictly hermetic, non-intrusive probes for: (1) concurrent `v1->v3` and `v2->v3` SQLite DB migration & ACK preservation, (2) 5-driver format compatibility (`codex`, `claude-code`/`cowork`, `antigravity`, `opencode`, `gemini-cli`), (3) 120-session incremental indexing idempotency & warm-sync (`<= 2000ms`) / FTS5 search (`<= 1500ms`) budgets, (4) `.goreleaser.yaml` + `scripts/install.sh` (`file://` bundle) atomic upgrade, 3-way `SKILL.md` refresh & tampered-checksum rejection, and (5) CLI / MCP / Python SDK / TypeScript SDK cross-surface parity.

## 2026-12-07 — Cross-Driver Systemic Audit & `v0.1.1` Release Hardening
- **PeerHost Subscription Live Push (`engine/watch.go`, `runtime/peer_host.go`)**: Fixed RPC method mismatch where subscription notifications called `message.deliver` while `PeerHost.handleRPC` only implemented `message.push` (causing `-32601` fallback to `queued_mailbox`). Added idempotent `messageId` support to `PeerHost.PushMessage`, aliased `message.deliver` -> `message.push`, and ensured `DeliveryState` only reports `transport_delivered` when `WakeupTriggered` is true.
- **Claude Code Hook Truthful Receipts & Metadata Preservation (`runtime/hooks.go`, `store/store.go`, `indexer/claude_sync.go`)**: Fixed `handleClaudeHookCheck` clobbering `CapabilitiesJSON`/`PID`/`GitBranch`/`running` status and prematurely calling `AckMessages` (faking `read_acked`). Aligned Claude hooks with Antigravity (`UndeliveredInboxMessages` + `MarkMessagesDelivered` -> `delivered_unacked`, `hookAttached=true`, explicit ack instruction). Hardened `UpsertSessionsBatch` with SQLite `json_patch` and introduced `UpsertSessionsBatchPassive` so passive JSONL/Desktop/brain scans merge metadata without clobbering `transcriptPath`, `hookAttached`, or live `attached`/`running` status.
- **Managed Codex / Claude Code / OpenCode / ACP Identity Coalescing & Progress Observability (`runtime/*_runtime.go`, `engine/turn_probe.go`, `indexer/`)**: Extended mid-turn `NotifyNativeSessionBinding` and native transcript resolution beyond Antigravity to managed Codex (streaming `codex exec --json` stdout for immediate `thread_id` + rollout binding), managed Claude Code (resume & completion `nativeSessionId` + JSONL binding), managed OpenCode (`sessionID` capture + `-s <id>` Turn 2+ resume), and ACP (`session/new` binding).
- **OpenCode Binary SQLite & Gemini CLI JSON Turn-Probe Safety (`engine/turn_probe.go`, `indexer/acp_sync.go`, `indexer/opencode_sync.go`, `mcp/caller.go`)**: Guarded `findExistingRawFileFromEvents` against opening binary `.db`/`.sqlite` files as JSONL (reporting `opencode_sqlite` with `progressObservable=false` honestly), added `parseGeminiChatJSON` for pretty-printed `~/.gemini/tmp/*/chats/*.json` files (`gemini_chat_json`), persisted `transcriptPath` in `syncGeminiChatFile`, fixed `syncOpenCodeSQLite` watermark persistence when `session_message` is absent, and distinguished `gemini-cli` from `antigravity` in `inferDriverHint`.
- **Verified Platform Boundaries (Non-Intrusion Preserved)**: Antigravity App idle wakeup remains strictly opt-in via user-enabled Sidecar (never auto-enabled in user config); Antigravity IDE has no Sidecar support (`hooks.json` next-invocation/pre-stop only); Claude Code hooks cannot wake already-idle sessions externally; Claude Cowork and OpenCode external SQLite sessions remain observed-only with honest `wakeupTriggered=false` and `progressObservable=false` receipts.

## 2026-12-07 — Protocol-Owner Default Auto-Subscribe, Identity Coalescing & Live New-Session Hardening (`v0.1.2`)
- **Single Protocol Owner (`core-go/internal/engine/delegation.go`)**: Added `EnsureDelegatedAutoWatch`, `PersistDelegationMeta`, `NotifyDelegatedTurnFailure`, and `CloseSubscriptionsForStoppedManagedSession` so `agent_spawn`, `agent_send(mode="turn")`, CLI (`agents spawn --bg`, `agents run --session`, `agents send --mode turn`), and Python/TypeScript SDKs automatically persist caller-to-target association, create or reuse a single deduplicated durable watch (`autoSubscribe=true` by default; explicit opt-out via `autoSubscribe=false` / `--auto-subscribe=false`), and return real `subscriptionId`, `subscriptionStatus`, `notifySessionUri`, `notifyDelivery`, `deliveryState`, and `wakeupCapability` directly in the launch receipt. Ordinary `mode="message"` strictly tracks delivery/read state only and never auto-subscribes.
- **Managed/Native Identity Coalescing Across Store & Watch (`store/store.go`, `store/subscriptions.go`, `engine/watch.go`)**: Added `SessionIdentityAliases` and Tier 1.5/2.5 native alias lookup in `GetSession`, deduplicated bound observed shadow rows in `ListSessionsFiltered`, made `CreateOrReuseSubscription`, `ListSubscriptions`, `ListLifecycleEvents`, and `ListDirectRepliesSince` identity-alias aware, fixed `WaitForCompletion` `BaselineCaptured` handling so `BaselineTurnSeq=0` never misses fast Turn 1 completions on restart/reconciliation, preserved DB-side `capabilities_json` across `PeerHost.runTurnLocked`, and ensured clean subscription closure on `agent_stop` / `agents stop`.
- **Live New-Session Bugs Caught & Fixed**: Real live Codex (`codex-cli 0.174.0`) and Antigravity (`agy 1.5.25`) acceptance in isolated `LAP_HOME` uncovered and fixed two real-world defects that mocks missed: (1) `ListSessionsFiltered` previously displayed duplicate observed shadow rows alongside coalesced managed sessions after `agents sync`, and (2) `CodexBackend.RunTurn` passed unsupported `--full-auto` and `-C` flags to `codex exec resume` on Turn 2+ (now passes `exec resume --json --skip-git-repo-check [opts] <threadId> <prompt>` with `cmd.Dir = session.Cwd`). Live Codex Turn 1 -> native coalescing -> Turn 2 via native URI -> clean stop, live Antigravity `agy` (`source=peer_uds+antigravity_transcript`, `offset=831`), and live Claude Code `turn_failed` auto-pushback (when local OAuth expired) all verified end-to-end without manual `agent_wait`.

## 2026-12-07 — Managed `turnId` Consistency Fix & Continuous Auto-Subscribe Semantics (`v0.1.3`)
- **Root Cause & Fix (`engine/turn_probe.go`)**: Independent live Antigravity verification of `v0.1.2` caught a real correlation defect where `agent_spawn` and `lifecycle_events` recorded the canonical `PeerHost` `turnId` (`turn-<hex>`), while `watch_subscriptions.result_turn_id` and the delivered `[LAP Lifecycle]` notification reported driver-internal `step-0`. Root cause: `probeManagedSession` built `snap.Turns` from `transcript_events` (which included Antigravity's indexed `step-0`/`step-1` events) before calling `reconcilePeerTurns`, leaving `TurnRecord{TurnSeq: 1, TurnID: "step-0"}` at index 0 ahead of the canonical `PeerHost` `turn-<hex>` entry so `evaluateWatchMatch(turnScope="next")` matched `step-0`. Fixed by reconstructing managed `snap.Turns` authoritatively from `PeerHost` `lifecycle_events` (`turnsFromLifecycleEvents`) + live `PeerStatusInfo` (`reconcilePeerTurns` deduplicating by `TurnID` or `TurnSeq`), enriching full output from `transcript_events` and overlaying mid-flight progress/milestones from raw files without ever replacing canonical `turnId`.
- **Default `continuous=true` & Closure Semantics (Intentional Design — Documented)**: Auto-subscribed delegated sessions intentionally default to `continuous=true` (`Once=false`, 2h TTL) because LAP managed sessions remain `idle` after `turn_quiescent` for verification and follow-up turns (`turn_quiescent` != final task completion) while guaranteeing single-owner reuse. Subscriptions auto-close cleanly with zero orphan workers on `agent_stop`/`agents stop` (`delivered`), `session_crashed` (`delivered`), explicit `cancel` (`cancelled`), or TTL expiry (`timed_out`).
- **Real-Machine Verification Boundary Preserved**: Re-verified live Antigravity (`agy`) end-to-end confirming `spawn.turnId == lifecycle_events.turn_id == subscription.resultTurnId == notification Turn <turnId>` (`turn-<hex>`, zero `step-0`). Local Claude Code OAuth remains expired on this workstation (honestly verified only for `turn_failed` pushback; no fabricated success).

## 2026-12-08 — ChatGPT Codex & Claude Desktop Detection/Setup Fixes + Grok Bot Observed Driver (`v0.1.9`)
- **ChatGPT / Codex Desktop Unified Binary Resolution & Setup Fallback (`runtime/codex_runtime.go`, `driver/codex.go`, `cli/setup.go`, `cli/doctor_readiness.go`)**: Added `ResolveCodexBinaryDetail()` discovering `LAP_CODEX_BIN`, `PATH`, `~/.local/bin/codex`, `~/.codex/packages/(standalone|app-server-daemon)/...`, `/Applications/ChatGPT.app/Contents/Resources/codex-cli/(bin/codex|CodexCLI.app/Contents/MacOS/codex)`, and `/Applications/Codex.app/...`. Wired all runtime/indexer/driver/doctor paths to use it and added idempotent `~/.codex/config.toml` `[mcp_servers.lap]` fallback in `agents setup --codex` and `--if-present` refresh.
- **Claude App Incremental Sync Pruning Fix & Setup Hardening (`indexer/claude_sync.go`, `runtime/claude_runtime.go`, `driver/claude.go`, `cli/setup.go`, `cli/doctor_readiness.go`)**: Fixed `walkFilesWithMtimePruned` skipping entire Claude Desktop (`claude-code-sessions/<org>/<acct>/local_*.json`, Cowork) and `~/.claude/projects/<slug>/` subtrees when parent directory `mtime` was older than the watermark (POSIX/APFS does not bump ancestor directory `mtime` on in-place file edits or depth-2 file creation); now filters individual files by file `mtime` without `filepath.SkipDir`. Added 1-level `claude-code/<version>/claude` bundle globs, `FilteredClaudeEnv()` in `setup --claude` and `syncClaudeLiveAgents`, idempotent `~/.claude.json` & `claude_desktop_config.json` MCP merge fallbacks, and explicit MCP/Desktop status in `agents doctor`.
- **Grok Bot Read-Only Observed Driver (`driver/grokbot.go`, `indexer/grokbot_sync.go`, `spec/v0.1/schema.json`, `validate/validate.go`, `runtime/manager.go`, `cli/doctor_readiness.go`)**: Added `grok-bot` observed-only driver and client-replica indexer scanning strictly allowlisted `desktop-status.json`, `local-exec-daemon.json`, and base32-decoded `sand-client-persistence/*.blob` (`roster.last-roster`, `selection.last-agent`, `transcript.replicas.<agentId>`) while never touching `sand-secrets.json` or credential files. Honestly reports `canSendTurn=false` / `canWakeFromIdle=false` and documents `agents` CLI usage via Grok Bot's `local-exec-daemon`.

## 2026-12-08 — Event-Driven Watch Architecture, O(1) Antigravity Refresh & SQLite WAL Hardening (`v0.1.10`)
- **Real-Workstation Incident**: 9 concurrent long-lived `agents __internal watch-session` background workers watching idle/stopped/crashed Antigravity sessions consumed ~480% CPU collectively, drove ~5,200 tps / ~188 MB/s disk I/O, and bloated `state.db-wal` to 2.0 GB.
- **Fundamental Architecture Fixes (Zero Polling Workarounds)**:
  1. **Event-Driven `PeerHost` UDS Push & `serve-session` Channel Wait (`rpc/rpc.go`, `runtime/peer_host.go`, `runtime/manager.go`, `cli/runtime_cmds.go`)**: Added monotonic `StateVersion` + broadcast channel + blocking `status.wait` JSON-RPC method on `PeerHost` (with per-connection context cancellation in `serveConn` and immediate socket EOF crash detection), plus `PeerHost.Done()` / `Manager.SessionDone()` eliminating the 100ms SQLite polling ticker in `serve-session`.
  2. **OS-Kernel `fsnotify` Watch Multiplexer & Zero-Heartbeat Leases (`engine/watch_events.go`, `engine/watch.go`, `store/subscriptions.go`)**: Replaced polling loops in `WaitForCompletion` and `RunSubscriptionWorker` with `sessionEventWatcher` using pure-Go `github.com/fsnotify/fsnotify` (`kqueue`/`inotify`/`ReadDirectoryChangesW`) watching target transcript files/dirs, active driver DBs (detached when idle), `state.db`/`state.db-wal` (filtered via cheap read-only `WatchStoreSentinel` so unrelated DB writes do 0 probes), and `PeerHost` UDS `status.wait`. Removed periodic SQLite `RenewSubscriptionLease` heartbeat writes (acquiring the lease once + `ReleaseSubscriptionLease` on exit; dead PIDs are still stolen immediately via `IsPIDAlive`), and armed exact-deadline timers only for `ExpiresAtMs` and opted-in `milestone`/`stall` schedules.
  3. **O(1) Antigravity Single-Session Refresh & Stateless Reconcile (`indexer/refresh.go`, `indexer/antigravity_sync.go`, `store/store.go`)**: Removed full `syncAntigravity` scans from `refreshAntigravitySession` and `ReconcileManagedAntigravityBinding`, replaced full `conversation_parents` table loads with single-row `lookupAntigravityParent`, added targeted `refreshAntigravityDirectChildren` for active sessions, and added driver-scoped `ListSessionsByDrivers` (eliminating 22k-row full-table `ListSessions` sweeps).
  4. **Raw Transcript Memoization, Crash Write Guard & SQLite WAL Hygiene (`engine/turn_probe.go`, `store/store.go`)**: Added bounded `parseDriverRawFileCached` keyed by `(driver, path, size, mtimeNano, headTailSHA1)` returning cloned slices, guarded `probeManagedSession` against rewriting `sessions.updated_at` on already-`crashed` sessions, enabled `synchronous(NORMAL)`, `wal_autocheckpoint(1000)`, and `journal_size_limit(67108864)` in `store.Open`, and added a lossless `WHERE` guard to `upsertSessionsBatch` so unchanged rows do not dirty B-tree pages or WAL frames.

## 2026-12-08 — MCP Hot-Reload Child-Process Reaping & `fsnotify` Binary Watch (`v0.1.12`)
- **Live Observation Catch**: Post-upgrade inspection on a real macOS workstation showed long-lived parent `agents mcp` processes accumulating up to 6 retired child `agents mcp` processes each (17 leaked children, ~550 MB RSS, 51+ open `state.db*` FDs) because `BinaryHotReloader` appended superseded backends to `retiredClients` and never closed them until parent exit, while polling `os.Stat` on a 15s `time.NewTicker`.
- **Root-Cause Fix (`mcp/hot_reload.go`, `mcp/hot_reload_and_contract_test.go`)**: Replaced `retiredClients` with reference-counted `hotReloadBackend` handles (`acquire`/`release`/`retire`/`forceClose`) so superseded child backends close and reap immediately once in-flight tool calls drain, and replaced the 15s polling ticker with a debounced `fsnotify` watcher on the executable's parent directory (guarded by `isSafeBinaryWatchDir` so `fsnotify.Add` is never called on any directory containing `state.db` / `LAP_HOME`).

## 2026-12-12 — 按目标刷新 Claude 会话，减少 MCP 读取放大

- 旧版单次读取会刷新所有 Claude 描述符，每次合并即使无变化也会写 SQLite 并触发跨进程通知。按 PID 读取时现在核对进程和会话 ID，缺失或复用时在本次请求内共享一次目录扫描，只更新请求目标。全量同步继续负责发现和核对其他会话。无时间戳时使用描述符文件的修改时间。
- 批量摘要按原顺序保留重复项和逐项错误，共享相同选择器的结果。取消后停止后续目标和增量解析。inbox 沿用订阅恢复与邮箱查询，跳过目标转录索引。摘要只取所需事件列，未读数保持最多 100 条的口径。Markdown 极小预算按 UTF-8 边界截断。
- Claude 增量事件与游标同事务提交，持有写锁后复核旧游标，避免并发读取重复追加。回归覆盖写事件或更新游标失败、过期批次、PID 复用、无变化时数据库版本和通知文件时间不变。
- 并发读者看到不同文件末尾时，较短的批次可能先提交。较长的批次按已提交的字节游标只写入剩余完整记录，保留同一记录的全部事件。追加或游标写入失败时，按目标读取返回错误，避免把旧摘要误报为刷新成功。原始文件已移除的历史会话仍可读取缓存。
- 在 macOS arm64 上用独立 HOME、LAP_HOME 和合成 JSONL 对照已安装的 v0.1.13，MCP stdio 已预热，服务端 GOMAXPROCS=1。31 个静态描述符共 310 条事件，外部连接持有 BEGIN IMMEDIATE 时，旧版单目标摘要在 300 秒仍未返回，取消后约 306.49 秒收到错误，修复版持锁下 11.79 毫秒成功返回。55 个描述符、每个目标 2,000 条事件，4 个并发请求各读 10 个目标，最后一个响应从 4,216.72 毫秒降到 642.18 毫秒。两次追加各 5 条后分别读取到 2,005 和 2,010 条。
- 以上为高负载下的单轮隔离观察，不能推断现场持锁时长。摘要仍需遍历目标事件以统计文件与媒体，实际有新增数据时仍需等待 SQLite 写锁。
- 取消与并发复测使用 10 个各有 10 条事件的目标，每个追加 5 条后在外部写锁下取消批量请求，解锁后确认各保留 10 条。4 个并发批量请求重试后均为 15 条，未出现重复序号。再次持写锁时静态批量摘要用时 20.18 毫秒。
- 订阅恢复的单会话刷新也改为按目标处理，保留自身子会话发现。对干净父会话先只读确认，无须持有写锁执行空 DELETE。旧子会话污染的事件与游标一起清理。Code 和 Cowork 静态读取在隔离写锁下均通过。
- macOS CI 中 webhook 测试的写入可先于异步 fsnotify 监听注册。旧基线和本次变更在注入 100 ms 注册延迟后均可复现。测试以原有不匹配消息作为就绪屏障，实际投递仍走文件通知，保留正常断言和运行时策略。修复后 race 正常 30 轮、延迟注入 5 轮均通过。

## 2026-12-12 — Codex steering and Desktop ownership

A Desktop stdio server can hold the writer lock while a separate daemon exposes the default control socket. Resuming on the daemon then fails with an active writer conflict. The previous watch path queued a wakeup even after injecting history. Both messages and watches now discover the owner and use a guarded turn/steer, without developer-role injection. Migration 0006 records the accepted turn or queue outcome for duplicate requests. The optional Desktop adapter exposes the bundled app-server over a private Unix socket for the lifetime of the original stdio connection.

Verified with an isolated local Responses fixture and the bundled macOS app-server. Explicit steering, ordinary messages and watch messages appeared in model input on the same turn with zero queue entries. See [setup and limitations](codex-steering.md).

## 2026-12-13 · 搜索排名与并发刷新

一次巡检同时发起 5 个带 `since` 和 `noSync` 的搜索，2 个约 28.5 秒后完成，3 个在约 300 秒失败。后续按会话限定的两次调用各用 107 ms。未读取查询内容，不能假设这些请求命中了相同词项，也没有证据将全部延迟归因于 SQL 或磁盘扫描。

搜索按会话更新时间过滤，旧会话重新活跃后，早期事件依旧可命中。因此不能按事件时间或简单的编号下界裁剪。现在先限定可见会话，在 FTS5 中只排列事件编号、BM25 得分和创建时间，等分等时按编号升序。选出候选页后再取正文与会话信息。保留原有候选窗口与每会话数量限制。普通搜索可在后台同步期间补充磁盘结果。`noSync` 在已有索引时只读索引，不因其他请求的刷新重复扫描目录。无事件的冷库仍直接检索并标记覆盖不完整。调用方应检查 `syncStatus`，不能凭部分索引上的零结果认定会话不存在。

`BenchmarkSessionSearchSince` 在隔离临时库中使用 200 个会话、2 万条交错事件和一个高频词，4 个会话通过时间过滤。macOS arm64，Go 1.27.5，GOMAXPROCS=2，5 次迭代，原查询 38.0 ms/op，改动后 10.9 ms/op。这个样本不能证明生产端到端延迟。宽搜索仍要遍历匹配项，同一 Store 仍共用单个 SQLite 连接。回归覆盖 5 路并发的排序一致性、旧会话早期事件、会话过滤、同分同时间、去重、缺少会话元数据的事件及冷库回退。

## 2026-12-13 · 订阅 watcher 空转与 PeerHost 误判崩溃

一台约 150 个 `agents` 进程同时运行的 Mac 上，10 个 `__internal watch-session` 合计占用约 382% CPU，单个 12 小时的 watcher 持续 45–65%。用 `go tool addr2line` 解析 `sample` 采样后，热点为 `WatchStoreSentinel` → `SessionIdentityAliases` → `findSessionByNativeAlias` 的 `capabilities_json LIKE` 与 `ListActiveChildSessions` 的 LIKE，以及按目标转录增量同步。watcher 监听共享的 `state.db-wal` 和 `state.db-notify`，用 kqueue 实测约 20 次写入/秒，来自所有 LAP 进程。每次唤醒都会对 2.5 万行 sessions、约 12 MB 的 `capabilities_json` 做两到三次全表 LIKE 扫描，watcher 实际上成了由全局写入驱动的忙循环。

迁移 `0008_session_lookup_indexes.sql` 为这三个查询加部分索引和覆盖索引：带 native 绑定键的会话（该机约 50 行）、starting/running 会话，以及 `messages(from_uri, created_at)`。查询谓词与索引条件逐项一致，测试用 `EXPLAIN QUERY PLAN` 固定计划。查询逻辑和匹配语义未变。子会话查询的 LIKE 原先缺少 `ESCAPE '\'`，父 URI 含 `_` 或 `%` 时匹配不到子会话，现已补上。

订阅方已退出的 watcher 会运行到过期，这是设计行为，不是泄漏：Codex 线程可经 `codex queue --resume` 唤醒，停止的托管会话也可续跑。因此不按订阅方状态提前结束订阅。

同一现场还有两个 `serve-session` 宿主进程存活、无子进程，但库里的会话已标记为 `crashed`，socket 文件也被删除。`ListSessionsFiltered` 每次列出会话时都会用 150 ms 超时连接每个活跃会话的 socket；托管路径的 `isManagedPeerSocketLive` 用 150 ms 的 `status.get` 探测。高负载下探测超时，PeerHost 就被判定为崩溃，socket 也被删除，宿主从此不可达，也不会退出。现在宿主 PID 存活时，按错误类型判断探测结果：连接被拒绝、socket 缺失或不是 socket，算作死亡，这样也能识别 PID 被复用的情况；仅超时（探测方过载，或 Linux 监听队列满时报告超时）不算死亡。调用方自身的上下文被取消时，直接返回该错误，不删除 socket。macOS 监听队列满时也会拒绝连接，这种极端情况仍可能误判为死亡。反过来，PID 存活但已卡死的宿主不会再被自动回收：`status.get` 一直超时，`turn.send` 等到 5 秒默认超时后报错，不会改用原生 CLI 续跑。
