# Engineering Log & Lessons Learned

This log tracks Milestone delivery, real-workstation verification results, and concrete engineering lessons discovered while building LAP v0.1.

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
