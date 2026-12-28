# Local Agent Protocol (LAP) Specification — v0.1 (Draft)

The key words "MUST", "MUST NOT", "REQUIRED", "SHALL", "SHALL NOT", "SHOULD", "SHOULD NOT", "RECOMMENDED", "MAY", and "OPTIONAL" in this document are to be interpreted as described in RFC 2119.

## 1. Wire Format, Transport & Strict Validation

1. Messages MUST be encoded as JSON-RPC 2.0 objects serialized as single-line NDJSON (`\n`-delimited).
2. Request `id` values MUST be non-empty strings or integers; `null` IDs MUST NOT be used.
3. JSON-RPC batch arrays MUST NOT be used.
4. Mutating RPC requests SHOULD accept an optional `clientRequestId` for client idempotency.
5. Vendor-specific or experimental extensions MUST live under the `_ext/<vendor>/<method>` namespace.
6. Local Unix Domain Sockets MUST be created with mode `0600` inside a `0700` user-owned runtime directory (`$XDG_RUNTIME_DIR/lap/` on Linux or `$TMPDIR/lap-<uid>/` on macOS). Implementations MUST NOT bind to `0.0.0.0` by default.
7. Implementations MUST strictly validate all RPC and MCP parameters against `spec/v0.1/schema.json` and `spec/v0.1/methods.json`. Invalid enums, malformed identifiers/expressions, negative bounds, inverted ranges (e.g. `turns="25:10"`), or conflicting options (e.g. `worktree=true` with `workspace="readonly"`) MUST be rejected with JSON-RPC `-32602` (`Invalid Params`) or an explicit MCP tool error rather than silently coerced. Documented input aliases MUST normalize deterministically (`in_turn` -> `inject`, `mailbox` -> `queue`, `worktree` -> `git_worktree`).

## 2. Tier 1 Daemonless Runtime & Storage

1. Reference implementations MUST support Tier 1 operation with zero mandatory global resident daemon.
2. Persistent state MUST reside inside a single isolated namespace `~/.agents/lap/` (overridable via `LAP_HOME`).
3. Implementations MUST lazily create files/subdirectories on demand; `agents init` MUST create only `state.db` initially inside `~/.agents/lap/`.
4. `state.db` MUST use SQLite WAL mode with `busy_timeout >= 5000` and apply all schema migrations in numeric order — combining SQL migrations under `spec/v0.1/migrations/` (`0001`–`0008`) with transactional Go migration `0009` (`core-go/internal/store/transcript_compression_migration.go`, single-transaction batched page reuse, direct cold Zstd compression, FTS rebuild, and preflight free-space check). Goose commits each migration version atomically: a preflight disk-space rejection leaves the prior version untouched, whereas an interruption inside `0009` during a multi-step upgrade (e.g. `v4 -> v9`) rolls back cleanly to `v8`.
5. Peer liveness MUST be verified lazily by checking `(pid, proc_start_ms)` and attempting a non-blocking Unix socket connect when `socket_path` is present. A connect that only times out while the PID is alive MUST NOT count as death (a loaded host may miss the probe budget); a refused or missing socket does. Dead peers MUST be marked `crashed`, their stale socket unlinked, and their claimed incomplete tasks released back to `pending`.
6. Durable watch subscriptions MUST operate without a global resident daemon: subscriptions and emitted lifecycle events MUST be persisted in `watch_subscriptions` and `lifecycle_events` in `state.db`, coordinated via time-bounded watcher leases (`watcher_pid`, `lease_until_ms`, `expires_at_ms`) with opportunistic lease takeover / crash recovery whenever any client queries, waits, or reconciles subscriptions.

## 3. Identity, Addressing & Ownership

1. Every session MUST have a globally unique Canonical URI of the form `lap://<driver>/<session_id>` matching `SessionUri` in `spec/v0.1/schema.json`.
2. User- and agent-facing selectors (`SessionSelector`) MUST resolve in 3 deterministic tiers:
   1. Canonical `lap://<driver>/<session_id>` URI.
   2. Exact full `SessionId` match (including IDs shorter than 4 characters).
   3. Unambiguous `SessionId` prefix or suffix of at least 4 characters (`>= 4`); shorter non-exact fragments MUST fail with a selector-too-short error, and multi-match fragments MUST fail with an ambiguity error listing candidates.
3. Sessions in a delegation tree SHOULD carry a hierarchical `LogicalPath` (`/root`, `/root/codex-reviewer`).
4. Every session MUST declare one of five `ownership` tiers:
   - `managed`: spawned and controlled directly by a LAP host.
   - `attached`: live local terminal / app-server / terminal-substrate session attached to LAP.
   - `external_mcp`: external UI client session self-registered via `identity.register` over MCP.
   - `ui_bridged`: closed GUI/Web session bridged by a community out-of-process UI/Browser driver.
   - `observed`: existing/legacy on-disk session discovered read-only; MAY be upgraded via `session.adopt` (`resumed`, `queued`, `forked`, `handed_off`, `desktop`, or `background`).

## 4. Steering, Messaging & Concurrency Invariants

1. Mid-turn steering (`turn.steer`) MUST be distinct from asynchronous peer messaging (`message.send`) and cancellation (`turn.interrupt`).
2. `turn.steer` MUST accept an optional optimistic lock `expectedTurnId` and MUST return an explicit `SteerDeliveryStatus`: `accepted_in_turn`, `queued_for_next_turn`, `degraded_interrupt`, or `rejected_turn_ended`.
3. `message.send` accepts `delivery` policy `auto`, `push`, or `queue` (alias `mailbox`) and MUST return an honest `deliveryActual`: `pushed_live`, `codex_queue_resume`, or `queued_mailbox`.
   - For a running Codex thread, auto and push SHOULD steer the current turn on its owning app-server. A matching turn ID is required for `pushed_live` with `steeredTurnId`. A lost response MUST NOT cause an automatic second submission. Explicit queue requests skip steering.
4. Persisted mailbox messages MUST follow a 3-state lifecycle:
   - `queued_unread`: stored in SQLite, not yet surfaced to the recipient.
   - `delivered_unacked`: delivered via push, hook, or read-only inbox peek (`delivered_at` set, `acked_at` unset).
   - `read_acked`: explicitly acknowledged via `message.ack` or `agent_send(mode="ack")` (`acked_at` set).
5. Only the owning process of a `managed` session MAY write directly to its underlying harness stream; other peers MUST forward via the session's Peer UDS. Exclusive writer conflicts MUST return `-32003` (`ACTIVE_WRITER_CONFLICT`).
6. Worktree-isolated sessions MUST default to `cleanupWorktree: "auto"`: clean worktrees with zero file changes and zero new commits SHOULD be pruned automatically, while dirty worktrees MUST be preserved and reported via `WorktreeArtifact`.
7. **Turn Boundary vs. Quiescent Work & Evidence Freshness Gate**:
   - Turn completion (`status = "idle"` / `turn_completed`) MUST NOT be reported as session or work completion (`session_quiescent`, `waitUntil = "quiescent"`) while `workPending == true` (including `awaiting_subagents`, `plan_mode_handoff`, or `queued_turn_pending`).
   - Implementations MUST NOT declare session or turn completion when `evidenceFreshness != "fresh"` (`stale_cached`, `refresh_failed`, or `source_missing`); when a refresh fails or the transcript source is missing, the watcher MUST surface `evidenceFreshness` and `refreshError` honestly rather than fabricating completion from stale cached state.
8. **Mailbox Persistence vs. Transport Wakeup vs. Recipient Ack**:
   - Persisting a notification to the SQLite mailbox (`deliveryState = "queued_unread"`) is strictly distinct from actively waking an idle recipient (`wakeupTriggered = true`, `deliveryState = "transport_delivered"`) and from explicit recipient processing (`recipientAcked = true`, `deliveryState = "read_acked"`).
   - Sessions MUST truthfully advertise `wakeupCapability` (`live_socket_push`, `antigravity_sidecar_push`, `claude_peer_push`, `codex_queue_resume`, `claude_hook_next_turn`, `antigravity_hook_next_turn`, or `none`) and `canWakeFromIdle`. Watchers MUST NOT claim `wakeupTriggered = true` or `deliveryChannel = "codex_queue_resume"` when only queueing to a mailbox (`queued_mailbox`), queuing without resume (`codex_queued_only`), waiting for a future hook boundary (`claude_hook_pending`), or operating pull-only (`pull_only`).
9. **Proactive Progress, Blocker, Reply & Stall Patrol (`0003_progress_and_patrol.sql`)**:
   - Durable subscriptions with `includeProgress = true` (default on background subscriptions) MUST patrol running turns and emit canonical `LifecycleEventKind` events: `turn_progress` (throttled by `progressIntervalMs`, default `60000`, and deduplicated by milestone signature so identical states are never re-emitted), `session_blocked` (surfaced immediately on `blocked` entry), `peer_reply` (new inbound peer message for the subscriber), and `stall_detected` (emitted only during genuine active turn execution when `turnState == "running"` on a non-terminal session not in a known external CI/timer/watcher/subagent wait and no transcript/task-log progress occurs for `stallTimeoutMs`, default `180000`, populating `stalledForMs`; stopped, crashed, completed, idle, or blocked sessions MUST retain active continuous subscriptions for future turns without emitting `stall_detected`).
   - Watchers MUST truthfully report `observationMode`: `native_push` when backed by a live `PeerHost` `.sock`/RPC stream, or `polled_degraded` when observing external harnesses via periodic transcript/SQLite refresh.
   - **Anti-Loop & Verification Boundary**: Automated lifecycle notifications (`[LAP Lifecycle]`, `channel = "watch"`) MUST NOT trigger automatic `agent_send` replies back to the notifier. Coordinators MUST treat `session_quiescent` / `turn_completed` as a verification checkpoint (inspecting actual output/files/tests before closing) and MUST cancel active subscriptions (`subscription.cancel` / `agent_wait(action="cancel")`) once the user's goal is closed.

## 5. Transcript Indexing & Harness Safety Boundaries

1. `transcript_events` MUST store truncated text snippets (`<= 4096` bytes) for FTS5 indexing together with `(raw_file, raw_offset, raw_len)` pointers rather than duplicating multi-megabyte raw tool outputs into SQLite.
2. `transcript_sources` MUST support opaque `cursor_token` values across `jsonl`, `sqlite`, `api`, `dom`, `watermark`, and `sqlite_sig` sources.
3. Drivers reading external harness SQLite databases (such as `~/.codex/state_*.sqlite`) MUST open them strictly read-only (`mode=ro`).
4. Drivers MUST NOT read private credential key files (such as `~/.claude/daemon/*.key` or `~/.claude/sessions/*.key`); active session discovery MUST use official CLI/RPC/Hook/MCP interfaces.

### 5.1 Normalized Transcript Storage, Compression & Rollback (Schema v9)

To support portable, language-neutral implementations alongside Go migration `0009`, schema v9 defines the following physical storage contract:

1. **Lookup & metadata tables**:
   - `transcript_session_refs(id INTEGER PRIMARY KEY AUTOINCREMENT, session_uri TEXT NOT NULL UNIQUE)`
   - `transcript_path_refs(id INTEGER PRIMARY KEY AUTOINCREMENT, raw_file TEXT NOT NULL UNIQUE)`
   - `transcript_storage_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)` — stores resumable compaction cursor (`compact_after_id`) and automatic compaction cooldown timestamp (`auto_compact_last_completed_ms`).
2. **Normalized `transcript_events` columns**:
   - Replaces inline `session_uri` and `raw_file` with integer foreign-key references `session_ref_id` and `raw_file_ref_id` plus `INDEX idx_transcript_events_session(session_ref_id, seq)`.
   - Adds `snippet_codec INTEGER NOT NULL DEFAULT 0` and `snippet_blob BLOB`:
     - `snippet_codec = 0`: uncompressed UTF-8 text stored in `text_snippet` (`snippet_blob IS NULL`).
     - `snippet_codec = 1`: single standard Zstandard frame (RFC 8878) stored in `snippet_blob` with `text_snippet = ''`. Decoders MUST reject empty blobs, invalid Zstd frames, and decoded payloads exceeding the 1 MiB safety cap (`1048576` bytes).
   - Unknown `snippet_codec` values MUST fail explicitly rather than silently returning empty text.
3. **Contentless FTS5 contract**:
   - `transcript_fts` uses `fts5(text_snippet, tool_name, files_touched, content='', contentless_delete=1)` with no SQLite triggers.
   - Application writes MUST insert, delete, and update `transcript_fts` synchronously in the same SQLite transaction as `transcript_events`.
   - Physical compaction (`snippet_codec` `0 <-> 1` with identical decoded text) MUST NOT modify `transcript_fts` and MUST use compare-and-swap guards so concurrent logical updates are never overwritten.
4. **Automatic bounded compaction**:
   - New databases SHOULD set `PRAGMA auto_vacuum = INCREMENTAL` before table creation.
   - Implementations MAY run time-bounded, resumable cold-snippet compaction (keeping the newest 5,000 events plaintext) on sync, search, listing, and maintenance paths using an independent non-blocking compaction lock (never holding `sync.lock`), honoring `LAP_DISABLE_AUTO_COMPACT=1` to disable automatic runs.
5. **Shared-database upgrade, active broker probe, disabling compression & legacy binary rollback**:
   - Schema v9 removes the inline `session_uri` column from `transcript_events`; older LAP binaries (`<= v0.1.21`) MUST NOT write to a v9 database.
   - Before upgrading an existing pre-compression database (`v1..v8`), `store.Open` probes `dbPath`-scoped UDS MCP broker sockets and non-blocking startup locks (`<sockPath>.lock`, covering the startup window between `store.Open` and `net.Listen`, while allowing a new `ServeBroker` to identify its own socket without deadlocking), and requires an exclusive cross-process legacy lease (`<dbPath>-legacy-lease.lock`). If an active or starting legacy MCP broker (`v0.1.19–v0.1.21`, not advertising schema v9) or an open deferred v8 Store lease is detected, `store.Open` defers migration `0009`, holds a shared legacy lease until `Close()`, and continues operating in legacy v8 writable compatibility mode so neither running legacy brokers nor already-open v8 connections fail with `no such column: session_uri`; once all legacy brokers and open v8 handles close, subsequent opens upgrade automatically. Note: idle legacy direct-stdio (`<= v0.1.18`), `LAP_MCP_DIRECT=1`, and HTTP MCP processes without a broker socket cannot be detected via SQLite alone, so operators SHOULD still stop legacy MCP processes, take a backup snapshot, upgrade, and restart MCP.
   - **Disabling compression (staying on v9)**: set `LAP_DISABLE_AUTO_COMPACT=1` to stop automatic compaction without downgrading schema; v9 readers continue decoding any already-compressed rows transparently. An interrupted `0009` upgrade transaction rolls back automatically to v8 via SQLite without manual downgrade.
   - **Rolling back to legacy `<= v0.1.21` binaries while preserving post-upgrade data**: stop any running upgraded (`v9`) LAP/MCP processes sharing that `state.db` (otherwise they will re-migrate to v9 on open; `--downgrade-legacy-schema` also probes active broker sockets and refuses to run while a live broker is detected), take a backup, and run `agents compact --downgrade-legacy-schema`. Downgrade executes inside a single atomic Goose `0009` Down transaction under `migrate.lock` (after an expanded-footprint disk-space preflight covering plaintext expansion, repeated session/path strings, FTS/index, and WAL): it validates zero dangling references, decodes compressed Zstd snippets in 2,000-row batches while recycling freed pages into `transcript_events_legacy_tmp`, verifies exact row counts before dropping normalized tables, restores `sqlite_sequence`, and rebuilds + `rank=1` integrity-checks legacy FTS5. Any decode failure, dangling reference, or crash rolls back atomically, leaving the original v9 schema, compressed rows, and compaction cursor untouched. `--decompress-all` remains an independent maintenance tool and is not required before `--downgrade-legacy-schema`.

## 6. OSC 7501 Program Status Integration

1. Implementations SHOULD parse OSC 7501 (`ESC ] 7501 ; ... ESC \`) and `OSC 133` prompt marks when observing terminal sessions.
2. Implementations SHOULD emit OSC 7501 status updates (`off`, `idle`, `working`, `blocked`, `error`, `done`, including hierarchical `id` and `blocked` `kind`) during managed subagent and workflow runs.

## 7. Compact MCP Surface & Self-Documenting Control API

1. Default stdio MCP servers (`agents mcp`) MUST expose the compact 7-tool core surface: `agents_list`, `sessions_search`, `session_read`, `agent_wait`, `agent_spawn`, `agent_send`, and `agent_stop` (with `--all-tools` or `LAP_MCP_ALL_TOOLS=1` optionally registering legacy CLI-overlap tools).
2. Read-oriented MCP tools MUST default to compact Markdown (`format="markdown"`) and support structured JSON (`format="json"`).
3. Implementations MUST expose `api.list` and `api.describe` backed by `spec/v0.1/methods.json` and `spec/v0.1/schema.json` so MCP tool surfaces remain compact while full driver and protocol schemas remain discoverable at runtime.
