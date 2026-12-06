# LAP Active Continuous Follow-Up — Telic Behavioral Verification

This directory is the canonical home of **LAP-specific** behavioral verification artifacts migrated from Telic (`674ba5f:examples/lap-followup-verification/`).

## Repository Ownership Boundary

- **`local-agent-protocol` (this repo, `verification/telic/`)**: owns LAP protocol behavioral laws, the external Telic Oracle plugin (`lap_followup_oracle.py`), the bounded-convergence Candidate/Certification plugin (`lap_followup_candidate.py`), the `telic.manifest/1` contract (`telic.yaml`), project-level regression tests (`test_telic_verification.py`), and the thin reproducible gate entrypoint (`run.py`).
- **`telic`**: owns the generic `telic.manifest/1` compiler, external subprocess `oracle.calibrate` engine, deferred `on_scope_commit` effect runtime, and durable SQLite `CulminationWitness` store (no LAP-specific domain laws).
- **`lap-maintenance`**: owns external maintenance orchestration, pinned repository/tool revisions, worktree lifecycle, and release/delivery coordination; it invokes this manifest/entrypoint as a black-box gate against candidate `agents` binaries without copying LAP laws or Telic engine code.

## Behavioral Laws Verified (`lap_followup_oracle.py`)

1. **`law.authorized_delegation_auto_subscribes_and_acks`**: User-authorized cross-agent delegation or continuous follow-up must create and confirm a bounded durable watch subscription immediately after dispatch.
2. **`law.meaningful_progress_blocked_and_completion_handled`**: Handles throttled meaningful progress, escalates `session_blocked`, and enforces monotonic event sequences without duplicate terminal notifications.
3. **`law.delivery_read_wakeup_distinction`**: Strictly separates `queued_unread`, `transport_delivered` (wakeup/push), and `read_acked` (only after explicit `subscription.ack` / `message.ack`).
4. **`law.verify_and_repair_resubscribe_loop`**: Requires deliverable verification on completion; failed deliverables must trigger feedback and re-subscription rather than premature closure.
5. **`law.cancel_dedup_and_bounded_watch`**: Enforces `dedupKey` coalescing, finite TTL/expiry bounds, and `subscription.cancel` cleanup on terminal closure.
6. **`law.real_agents_cli_contract`**: Runs a hermetic black-box probe against the candidate `agents` binary (`LAP_AGENTS_BIN`, repo `./bin/agents`, or `PATH`) inside a fresh temporary directory isolating `LAP_HOME`, `HOME`, `XDG_RUNTIME_DIR`, `LAP_CODEX_HOME`, `LAP_CLAUDE_HOME`, and `LAP_ANTIGRAVITY_HOME` (never touches host `~/.agents/lap`).

## Calibration Mutants (Pre-Run Fail-Closed Gate)

All 7 mutants must be killed (`survived == []`) before any candidate policy can be certified:

- `mutant.skip_auto_subscribe_on_delegation`
- `mutant.conflate_delivered_with_read_acked`
- `mutant.drop_blocked_event`
- `mutant.close_without_verification_resubscribe`
- `mutant.duplicate_subscription_leak`
- `mutant.unbounded_watch_no_expiry`
- `mutant.skip_cancel_on_close`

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
