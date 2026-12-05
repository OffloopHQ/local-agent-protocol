# LAP Black-Box Conformance Suite

`conformance/run.py` validates any `agents` CLI implementation (Phase 1 Go `core-go` or future Rust `core-rs`) strictly as a black box using an isolated temporary `LAP_HOME` and `LAP_SKILL_PATH`.

## Running

```bash
make conformance
# or directly:
python3 conformance/run.py ./bin/agents
```

## Checks Covered (v0.1)

1. `agents --version` prints version metadata and exits 0.
2. `agents api list --json` returns the LAP v0.1 RPC catalog including `turn.steer` and `session.adopt`.
3. `agents api describe turn.steer` returns the exact method schema.
4. `agents __internal skill` outputs the live version-synced Skill guide.
5. `agents doctor --json` returns valid JSON diagnostics without mutating host state.
6. `agents init --dry-run` does not create `state.db`.
7. `agents init` inside an isolated temp `LAP_HOME` creates only `state.db` (lazy creation invariant) and writes the Skill stub to `LAP_SKILL_PATH`.
8. `agents ls --json` returns a valid empty session list on a fresh `state.db`.
9. `agents mcp` handles JSON-RPC 2.0 `initialize` and `tools/list` over stdio with `<= 10` compact tools.
