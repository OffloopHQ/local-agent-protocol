# LAP Active Continuous Follow-Up — Telic Behavioral Verification

This directory is the canonical home of **LAP-specific** behavioral verification artifacts migrated from Telic (`674ba5f:examples/lap-followup-verification/`).

## Repository Ownership Boundary

- **`local-agent-protocol` (this repo, `verification/telic/`)**: owns LAP protocol behavioral laws, the external Telic Oracle plugins (`lap_followup_oracle.py`, `lap_repo_oracle.py`), the bounded-convergence Candidate/Certification plugin (`lap_followup_candidate.py`), the `telic.manifest/1` contracts (`telic.yaml` for follow-up behavioral verification and `maintain.telic.yaml` for worktree patch convergence), project-level regression tests (`test_telic_verification.py`), and the thin reproducible gate entrypoint (`run.py`).
- **`telic`**: owns the generic `telic.manifest/1` compiler, external subprocess `oracle.calibrate` engine, deferred `on_scope_commit` effect runtime, and durable SQLite `CulminationWitness` store (no LAP-specific domain laws).
- **`lap-maintenance`**: owns external maintenance orchestration, pinned repository/tool revisions, worktree lifecycle, and release/delivery coordination; it invokes this manifest/entrypoint as a black-box gate against candidate `agents` binaries without copying LAP laws or Telic engine code.

## Behavioral Laws Verified (`lap_followup_oracle.py`)

1. **`law.authorized_delegation_auto_subscribes_and_acks`**: User-authorized cross-agent delegation or continuous follow-up must create and confirm a bounded durable watch subscription immediately after dispatch.
2. **`law.meaningful_progress_blocked_and_completion_handled`**: Handles throttled meaningful progress, escalates `session_blocked`, and enforces monotonic event sequences without duplicate terminal notifications.
3. **`law.delivery_read_wakeup_distinction`**: Strictly separates `queued_unread`, `transport_delivered` (wakeup/push), and `read_acked` (only after explicit `subscription.ack` / `message.ack`).
4. **`law.verify_and_repair_resubscribe_loop`**: Requires deliverable verification on completion; failed deliverables must trigger feedback and re-subscription rather than premature closure.
5. **`law.cancel_dedup_and_bounded_watch`**: Enforces `dedupKey` coalescing, finite TTL/expiry bounds, and `subscription.cancel` cleanup on terminal closure.
6. **`law.real_agents_cli_contract`** + live `.sock`/`mcp` state-machine laws: Hermetic black-box CLI, `.sock` optimistic-lock `steer`, clean/dirty worktree `stop --cleanup auto`, and live `agents mcp` subscription lifecycle inside isolated temp directories (never touches host `~/.agents/lap` or vendor homes).
7. **`law.historical_db_upgrade_preservation`** (P2): Concurrent multi-process upgrades from real `v1` (`0001_init.sql`) and `v2` (`0001+0002`) databases to `v3` preserving sessions, `messages.acked_at`, `watch_subscriptions.acked_event_seq`, and `delivery_state='read_acked'`.
8. **`law.multi_driver_format_compatibility`** (P2): Read-only indexing & FTS5 search across all 5 LAP driver families (`codex` SQLite+JSONL, `claude-code` + `claude-cowork`, `antigravity` parent+subagent, `opencode` SQLite+JSON, `gemini-cli` JSON).
9. **`law.indexing_correctness_and_perf_budget`** (P2): Zero-duplicate warm-sync idempotency (`eventsIndexed == 0` when unchanged, `<= 2000ms` over 120 seeded session files) and incremental delta append + FTS5 search (`<= 1500ms`).
10. **`law.release_asset_and_upgrade_contract`** (P2): `.goreleaser.yaml` matrix verification, hermetic `scripts/install.sh` (`LAP_RELEASE_BASE_URL=file://...`) atomic upgrade + 3-way `SKILL.md` (`lap-stub: "4"`) refresh, and fail-closed rejection of tampered `checksums.txt`.
11. **`law.cli_mcp_sdk_surface_parity`** (P2): Cross-surface equivalence across CLI (`ls`/`search`/`handoff`), MCP (`agents_list`/`sessions_search`/`session_read`), Python SDK (`sdk/python`), and TypeScript SDK (`sdk/typescript`) over the same isolated `LAP_HOME`.

## Calibration Mutants (Pre-Run Fail-Closed Gate)

All 17 mutants (7 policy mutants + 10 real binary protocol fault-injection shims) must be killed (`survived == []`) before any candidate policy or repository patch can be certified:

- `mutant.skip_auto_subscribe_on_delegation`
- `mutant.conflate_delivered_with_read_acked`
- `mutant.drop_blocked_event`
- `mutant.close_without_verification_resubscribe`
- `mutant.duplicate_subscription_leak`
- `mutant.unbounded_watch_no_expiry`
- `mutant.skip_cancel_on_close`
- `mutant.bin_dishonest_offline_delivery`
- `mutant.bin_premature_inbox_read_ack`
- `mutant.bin_ignore_stale_turn_steer`
- `mutant.bin_corrupt_worktree_stop_cleanup`
- `mutant.bin_vendor_dir_intrusion`
- `mutant.bin_drop_legacy_subscription_ack_on_upgrade`
- `mutant.bin_drop_multidriver_discovery`
- `mutant.bin_duplicate_incremental_index_or_budget_breach`
- `mutant.bin_skip_skill_refresh_or_checksum_gate`
- `mutant.bin_cli_mcp_surface_divergence`

## Worktree Maintenance Contract (`maintain.telic.yaml` + `lap_repo_oracle.py`)

`maintain.telic.yaml` pairs Telic's `worktree-agent` (`telic plugin-serve worktree-agent`, `coding_agent.propose_patch` -> deferred `on_scope_commit` `workspace.apply_patch`) with LAP's independent `lap_repo_oracle.py` (`oracle.verify_lap_worktree`). Every candidate worktree must pass:

1. Protected-path anti-tamper guard (`verification/telic/`, `conformance/`, `spec/`, `scripts/verify-docs-and-contracts.py`)
2. Candidate Go build (`go build ./core-go/cmd/agents`)
3. Full live Go CLI + `agents mcp` + P2 compatibility/upgrade/perf/release/parity state-machine verification (`18` reach states, `17/17` calibration mutants)
4. Hermetic `go test -race`
5. Immutable baseline 25-check black-box conformance (`conformance/run.py`)
6. Docs and contracts verification (`scripts/verify-docs-and-contracts.py`)
7. Python & TypeScript Workflow SDK suites (`sdk/python`, `sdk/typescript`; skippable via `LAP_MAINTAIN_SKIP_SDKS=1`)

## Explicit Non-Intrusive Scope & Unsupported Boundaries

- Verification is strictly hermetic and non-intrusive: it never reads host credentials, never writes to `~/.agents/lap/` or vendor home directories, and contains no exploit/offensive workflows.
- Out of scope for automated hermetic verification: live desktop GUI window automation (Antigravity/Claude Desktop UI click-through), external cloud OAuth/API tokens, and real GitHub Release network uploads (handled by `release.yml` on tagged releases).

## Reproducible Verification Entrypoints

### 1. LAP Standalone CI Gate (zero external dependencies)

```sh
# Builds ./bin/agents and runs both the black-box plugin gate and unit tests
make verify-telic

# Or invoke the thin gate directly with JSON summary output
LAP_AGENTS_BIN="$PWD/bin/agents" python3 verification/telic/run.py --agents-bin ./bin/agents --json
```

### 2. External Pinned `telic` CLI Gate (used by developers and `lap-maintenance`)

```sh
# Full end-to-end gate (Stage A plugins + Stage B external `telic apply` + fail-closed negative check)
TELIC_BIN=/path/to/telic LAP_AGENTS_BIN="$PWD/bin/agents" \
  python3 verification/telic/run.py --require-telic --json

# Direct `telic apply` against a durable temporary SQLite store
LAP_AGENTS_BIN="$PWD/bin/agents" \
  /path/to/telic apply verification/telic/telic.yaml \
  --store sqlite:/tmp/telic-lap-followup.db
```

## Environment Contract

- `LAP_AGENTS_BIN`: Absolute path to the candidate `agents` binary under black-box test (falls back to `<repo>/bin/agents`, then `PATH`).
- `TELIC_BIN`: Optional path to a pinned external `telic` binary (required when `--require-telic` is passed).
- `TELIC_LAP_CERT_RECEIPT`: Optional temporary file path for `lap_followup.certify_behavior` effect dispatch/reconciliation receipts.
- `LAP_HOME` / `HOME` / `XDG_RUNTIME_DIR` / `LAP_*_HOME`: Always overridden per-probe inside a temporary directory by `lap_followup_oracle.py` and `run.py` so host `~/.agents/lap` is never modified.
