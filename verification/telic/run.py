#!/usr/bin/env python3
"""Thin reproducible verification entrypoint for LAP Telic behavioral laws.

Owned by `local-agent-protocol` (`verification/telic/`).

Runs:
  1. Stage A (always-on, zero third-party dependencies): validates `telic.yaml` contract,
     exercises `lap_followup_candidate.py` and `lap_followup_oracle.py` as real black-box
     `telic.plugin/1` stdio subprocesses (calibration 7/7 mutants killed, Attempt 1 -> Attempt 2
     bounded convergence, isolated `LAP_HOME` black-box probe against candidate `agents`,
     effect dispatch/reconcile, and fail-closed rejection on a dishonest `agents` stub).
  2. Stage B (when `--telic-bin`, `TELIC_BIN`, or `telic` in PATH is available, or mandatory
     when `--require-telic` is passed): runs `<telic> apply verification/telic/telic.yaml`
     with a durable temporary SQLite store and verifies `ApplyReport` admission + fail-closed
     rejection on a broken `agents` stub.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

EXPECTED_MIN_REACH = [
    "followup.delegation_subscribed",
    "followup.progress_throttled",
    "followup.blocked_handled",
    "followup.delivery_vs_read_checked",
    "followup.repair_resubscribed",
    "followup.dedup_coalesced",
    "followup.cancelled_cleanly",
    "followup.real_agents_probed",
    "followup.mcp_watch_coalesced_and_hinted",
    "followup.mcp_live_lifecycle_and_cancel",
    "followup.mcp_mailbox_and_turn_guard",
    "followup.sock_steer_optimistic_lock_and_worktree_stop",
    "followup.vendor_readonly_non_intrusion",
    "followup.historical_db_upgraded",
    "followup.multi_driver_formats_indexed",
    "followup.cli_mcp_sdk_parity_verified",
    "followup.indexing_idempotent_and_within_budget",
    "followup.release_asset_and_install_verified",
]

EXPECTED_MAINTAIN_MIN_REACH = [
    "repo.patch_guard_checked",
    "repo.go_built",
    "repo.state_machine_verified",
    "repo.go_tests_passed",
    "repo.conformance_passed",
    "repo.contracts_verified",
    "repo.sdks_verified",
]

EXPECTED_MUTANTS = [
    "mutant.skip_auto_subscribe_on_delegation",
    "mutant.conflate_delivered_with_read_acked",
    "mutant.drop_blocked_event",
    "mutant.close_without_verification_resubscribe",
    "mutant.duplicate_subscription_leak",
    "mutant.unbounded_watch_no_expiry",
    "mutant.skip_cancel_on_close",
    "mutant.bin_dishonest_offline_delivery",
    "mutant.bin_premature_inbox_read_ack",
    "mutant.bin_ignore_stale_turn_steer",
    "mutant.bin_corrupt_worktree_stop_cleanup",
    "mutant.bin_vendor_dir_intrusion",
    "mutant.bin_drop_legacy_subscription_ack_on_upgrade",
    "mutant.bin_drop_multidriver_discovery",
    "mutant.bin_duplicate_incremental_index_or_budget_breach",
    "mutant.bin_skip_skill_refresh_or_checksum_gate",
    "mutant.bin_cli_mcp_surface_divergence",
]


def _extract_yaml_list_block(text: str, key: str) -> list[str]:
    """Extract a simple indented `- item` list under `<key>:` using stdlib only."""
    lines = text.splitlines()
    items: list[str] = []
    in_block = False
    base_indent = -1
    key_re = re.compile(rf"^(\s*){re.escape(key)}:\s*$")
    for line in lines:
        if not in_block:
            m = key_re.match(line)
            if m:
                in_block = True
                base_indent = len(m.group(1))
            continue
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        indent = len(line) - len(line.lstrip(" "))
        if indent <= base_indent:
            break
        stripped = line.strip()
        if stripped.startswith("- "):
            val = stripped[2:].strip().strip('"').strip("'")
            items.append(val)
    return items


def validate_manifest_contract(manifest_path: Path) -> dict[str, Any]:
    if not manifest_path.is_file():
        raise AssertionError(f"missing verification manifest: {manifest_path}")
    text = manifest_path.read_text(encoding="utf-8")
    if 'manifest_version: "telic.manifest/1"' not in text:
        raise AssertionError("telic.yaml must declare manifest_version: \"telic.manifest/1\"")
    if "independent_binding: true" not in text:
        raise AssertionError("telic.yaml criterion must declare independent_binding: true")
    if "dispatch: on_scope_commit" not in text:
        raise AssertionError("telic.yaml effect must declare dispatch: on_scope_commit")

    min_reach = _extract_yaml_list_block(text, "min_reach")
    mutants = _extract_yaml_list_block(text, "calibration_mutants")
    if min_reach != EXPECTED_MIN_REACH:
        raise AssertionError(f"min_reach mismatch: expected {EXPECTED_MIN_REACH}, got {min_reach}")
    if mutants != EXPECTED_MUTANTS:
        raise AssertionError(f"calibration_mutants mismatch: expected {EXPECTED_MUTANTS}, got {mutants}")

    def _extract_int(name: str, default: int) -> int:
        m = re.search(rf"(?m)^\s*{re.escape(name)}:\s*(\d+)\s*$", text)
        return int(m.group(1)) if m else default

    return {
        "manifest": str(manifest_path),
        "seed": _extract_int("seed", 42),
        "cases": _extract_int("cases", 48),
        "max_steps": _extract_int("max_steps", 14),
        "min_reach": min_reach,
        "calibration_mutants": mutants,
    }


def resolve_agents_bin(explicit: str | None) -> Path:
    candidates: list[str] = []
    if explicit:
        candidates.append(explicit)
    if env_bin := os.environ.get("LAP_AGENTS_BIN", "").strip():
        candidates.append(env_bin)
    repo_bin = Path(__file__).resolve().parents[2] / "bin" / "agents"
    if repo_bin.is_file():
        candidates.append(str(repo_bin))
    if path_bin := shutil.which("agents"):
        candidates.append(path_bin)

    for cand in candidates:
        p = Path(cand).expanduser().resolve()
        if p.is_file() and os.access(p, os.X_OK):
            return p
    raise AssertionError(
        "candidate `agents` binary not found (pass --agents-bin, set LAP_AGENTS_BIN, or run `make build`)"
    )


def resolve_telic_bin(explicit: str | None) -> Path | None:
    candidates: list[str] = []
    if explicit:
        candidates.append(explicit)
    if env_bin := os.environ.get("TELIC_BIN", "").strip():
        candidates.append(env_bin)
    if path_bin := shutil.which("telic"):
        candidates.append(path_bin)
    for cand in candidates:
        p = Path(cand).expanduser().resolve()
        if p.is_file() and os.access(p, os.X_OK):
            return p
    return None


def invoke_plugin(script: Path, payload: dict[str, Any], env: dict[str, str]) -> dict[str, Any]:
    proc = subprocess.run(
        [sys.executable, str(script)],
        input=json.dumps(payload),
        capture_output=True,
        text=True,
        cwd=str(script.parent),
        env=env,
        timeout=120,
        check=False,
    )
    if proc.returncode != 0:
        raise AssertionError(
            f"plugin {script.name} exited {proc.returncode}:\nstdout={proc.stdout}\nstderr={proc.stderr}"
        )
    return json.loads(proc.stdout)


def write_broken_agents_stub(path: Path) -> None:
    script = """#!/usr/bin/env python3
import json, sys
args = sys.argv[1:]
if args[:2] == ["api", "list"]:
    methods = [{"name": n} for n in [
        "session.spawn", "message.send", "message.inbox", "message.ack",
        "subscription.ack", "subscription.cancel", "event.turn", "event.status",
    ]]
    print(json.dumps({"methods": methods}))
elif args[:1] == ["send"]:
    print(json.dumps({"deliveryActual": "pushed_live"}))
else:
    print(json.dumps({"messages": []}))
"""
    path.write_text(script, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def run_stage_a_plugins(
    verif_dir: Path, manifest_meta: dict[str, Any], agents_bin: Path
) -> dict[str, Any]:
    candidate_py = verif_dir / "lap_followup_candidate.py"
    oracle_py = verif_dir / "lap_followup_oracle.py"

    with tempfile.TemporaryDirectory(prefix="lap-telic-stage-a-") as tmp_dir:
        tmp = Path(tmp_dir)
        receipt_path = tmp / "cert-receipt.json"
        env = dict(os.environ)
        env["LAP_AGENTS_BIN"] = str(agents_bin)
        env["TELIC_LAP_CERT_RECEIPT"] = str(receipt_path)
        env.pop("TELIC_LAP_SKIP_LIVE_PROBE", None)

        # 1. Plugin `describe` handshake
        cand_desc = invoke_plugin(candidate_py, {"type": "describe"}, env)
        orac_desc = invoke_plugin(oracle_py, {"type": "describe"}, env)
        assert cand_desc.get("type") == "manifest", f"unexpected candidate describe: {cand_desc}"
        assert orac_desc.get("type") == "manifest", f"unexpected oracle describe: {orac_desc}"
        assert cand_desc["manifest"]["plugin_version"] == "telic.plugin/1"
        assert orac_desc["manifest"]["plugin_version"] == "telic.plugin/1"

        # 2. Pre-run fail-closed calibration gate (7/7 mutants killed)
        cal_resp = invoke_plugin(
            oracle_py,
            {
                "type": "call",
                "component": "oracle.calibrate",
                "input": {
                    "seed": manifest_meta["seed"],
                    "cases": manifest_meta["cases"],
                    "max_steps": manifest_meta["max_steps"],
                    "calibration_mutants": manifest_meta["calibration_mutants"],
                },
            },
            env,
        )
        cal_val = cal_resp["value"]
        assert cal_val["survived"] == [], f"calibration mutants survived: {cal_val}"
        assert cal_val["killed"] == manifest_meta["calibration_mutants"], f"killed mismatch: {cal_val}"

        # 3. Attempt 1: missing auto-subscription must be rejected with shrunk counterexample
        cand1 = invoke_plugin(
            candidate_py,
            {
                "type": "call",
                "component": "lap_followup.propose_policy",
                "input": {"attempt_ctx": {"attempt": 1, "prior_verdicts": []}},
            },
            env,
        )["value"]
        v1 = invoke_plugin(
            oracle_py,
            {
                "type": "call",
                "component": "oracle.verify_lap_followup",
                "input": {
                    "candidate": cand1,
                    "seed": manifest_meta["seed"],
                    "cases": manifest_meta["cases"],
                    "max_steps": manifest_meta["max_steps"],
                },
            },
            env,
        )["value"]
        assert v1["status"] == "violated", f"expected Attempt 1 violated, got {v1}"
        assert v1["fingerprint"]["law"] == "law.authorized_delegation_auto_subscribes_and_acks"
        assert not receipt_path.exists(), "Attempt 1 must not dispatch certification effect"

        # 4. Attempt 2: repaired from prior_verdicts -> satisfied + real candidate `agents` probed
        cand2 = invoke_plugin(
            candidate_py,
            {
                "type": "call",
                "component": "lap_followup.propose_policy",
                "input": {"attempt_ctx": {"attempt": 2, "prior_verdicts": [v1]}},
            },
            env,
        )["value"]
        assert cand2["candidate_id"] == "lap-followup-policy-v2-verified"
        v2 = invoke_plugin(
            oracle_py,
            {
                "type": "call",
                "component": "oracle.verify_lap_followup",
                "input": {
                    "candidate": cand2,
                    "seed": manifest_meta["seed"],
                    "cases": manifest_meta["cases"],
                    "max_steps": manifest_meta["max_steps"],
                },
            },
            env,
        )["value"]
        assert v2["status"] == "satisfied", f"expected Attempt 2 satisfied, got {v2}"
        reached = v2["evidence"]["reached_states"]
        for tag in manifest_meta["min_reach"]:
            assert tag in reached, f"missing min_reach tag {tag!r} in {reached}"
        probe = v2["evidence"]["real_agents_probe"]
        assert probe["agents_bin"] == str(agents_bin)
        assert probe["offline_delivery_actual"] == "queued_mailbox"

        # 5. Deferred effect prepare -> dispatch -> reconcile idempotency
        prep = invoke_plugin(candidate_py, {"type": "prepare_effect", "intent_id": "cert-1"}, env)
        assert prep["type"] == "prepared"
        disp = invoke_plugin(
            candidate_py,
            {
                "type": "dispatch_effect",
                "intent_id": "cert-1",
                "attempt": 1,
                "input": cand2,
            },
            env,
        )
        assert disp["type"] == "effect_result" and disp["outcome"] == "applied"
        rec = invoke_plugin(
            candidate_py,
            {"type": "reconcile_effect", "intent_id": "cert-1", "attempt": 1},
            env,
        )
        assert rec["type"] == "reconciliation_result" and rec["resolution"] == "confirmed_applied"

        # 6. Fail-closed negative check against dishonest `agents` stub
        bad_stub = tmp / "broken_agents.py"
        write_broken_agents_stub(bad_stub)
        bad_env = dict(env)
        bad_env["LAP_AGENTS_BIN"] = str(bad_stub)
        bad_v = invoke_plugin(
            oracle_py,
            {
                "type": "call",
                "component": "oracle.verify_lap_followup",
                "input": {
                    "candidate": cand2,
                    "seed": manifest_meta["seed"],
                    "cases": manifest_meta["cases"],
                    "max_steps": manifest_meta["max_steps"],
                },
            },
            bad_env,
        )["value"]
        assert bad_v["status"] == "violated", f"dishonest agents stub must fail closed: {bad_v}"
        assert bad_v["fingerprint"]["code"] == "unexpected_delivery_actual"

        return {
            "status": "passed",
            "agentsBin": str(agents_bin),
            "mutantsKilled": len(cal_val["killed"]),
            "mutantsSurvived": len(cal_val["survived"]),
            "reachedStates": reached,
            "failClosedChecked": True,
        }


def run_stage_b_telic_cli(
    telic_bin: Path, manifest_path: Path, manifest_meta: dict[str, Any], agents_bin: Path
) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="lap-telic-stage-b-") as tmp_dir:
        tmp = Path(tmp_dir)
        store_db = tmp / "telic-lap-followup.db"
        receipt_path = tmp / "cert-receipt.json"

        env = dict(os.environ)
        env["LAP_AGENTS_BIN"] = str(agents_bin)
        env["TELIC_LAP_CERT_RECEIPT"] = str(receipt_path)
        env["LAP_HOME"] = str(tmp / "lap-home")
        env["HOME"] = str(tmp / "home")
        env["XDG_RUNTIME_DIR"] = str(tmp / "xdg-runtime")
        env["LAP_CODEX_HOME"] = str(tmp / "codex")
        env["LAP_CLAUDE_HOME"] = str(tmp / "claude")
        env["LAP_ANTIGRAVITY_HOME"] = str(tmp / "antigravity")
        for key in (
            "LAP_HOME",
            "HOME",
            "XDG_RUNTIME_DIR",
            "LAP_CODEX_HOME",
            "LAP_CLAUDE_HOME",
            "LAP_ANTIGRAVITY_HOME",
        ):
            os.makedirs(env[key], mode=0o700, exist_ok=True)
        env.pop("TELIC_LAP_SKIP_LIVE_PROBE", None)

        proc = subprocess.run(
            [
                str(telic_bin),
                "apply",
                str(manifest_path),
                "--store",
                f"sqlite:{store_db}",
            ],
            capture_output=True,
            text=True,
            env=env,
            timeout=180,
            check=False,
        )
        if proc.returncode != 0:
            raise AssertionError(
                f"telic apply failed (rc={proc.returncode}):\nstdout={proc.stdout}\nstderr={proc.stderr}"
            )
        report = json.loads(proc.stdout)
        assert report.get("outcome") == "completed", f"unexpected telic apply outcome: {report}"
        assert report.get("attempts") == 2, f"expected 2 attempts, got {report.get('attempts')}"
        assert len(report.get("calibration_mutants_killed") or []) == len(EXPECTED_MUTANTS)
        assert not (report.get("calibration_mutants_survived") or [])
        witness = report.get("witness") or {}
        assert witness.get("independent_binding") is True, f"expected independent_binding=true: {witness}"
        reached = report.get("reached_states") or []
        for tag in manifest_meta["min_reach"]:
            assert tag in reached, f"missing reached state {tag!r} in telic apply report: {reached}"
        assert receipt_path.is_file(), "expected on_scope_commit receipt file to be written"
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        assert receipt.get("candidate_id") == "lap-followup-policy-v2-verified"

        # Fail-closed negative check via real `telic apply`
        bad_stub = tmp / "broken_agents.py"
        write_broken_agents_stub(bad_stub)
        bad_receipt = tmp / "bad-receipt.json"
        bad_store = tmp / "telic-bad.db"
        bad_env = dict(env)
        bad_env["LAP_AGENTS_BIN"] = str(bad_stub)
        bad_env["TELIC_LAP_CERT_RECEIPT"] = str(bad_receipt)
        bad_proc = subprocess.run(
            [
                str(telic_bin),
                "apply",
                str(manifest_path),
                "--store",
                f"sqlite:{bad_store}",
            ],
            capture_output=True,
            text=True,
            env=bad_env,
            timeout=60,
            check=False,
        )
        assert bad_proc.returncode != 0, f"expected broken agents to fail telic apply: {bad_proc.stdout}"
        assert not bad_receipt.exists(), "broken agents must not trigger on_scope_commit receipt"

        return {
            "status": "passed",
            "telicBin": str(telic_bin),
            "outcome": report["outcome"],
            "attempts": report["attempts"],
            "mutantsKilled": len(report["calibration_mutants_killed"]),
            "independentBinding": witness["independent_binding"],
            "failClosedChecked": True,
        }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run LAP-owned Telic behavioral verification against a real candidate `agents` binary."
    )
    parser.add_argument("--agents-bin", default=None, help="Path to candidate `agents` binary")
    parser.add_argument("--telic-bin", default=None, help="Optional path to external pinned `telic` CLI")
    parser.add_argument(
        "--require-telic",
        action="store_true",
        help="Fail if no external `telic` binary is provided or found in PATH",
    )
    parser.add_argument(
        "--manifest",
        default=str(Path(__file__).resolve().parent / "telic.yaml"),
        help="Path to LAP telic.yaml manifest",
    )
    parser.add_argument("--json", action="store_true", help="Emit JSON verification summary")
    args = parser.parse_args()

    manifest_path = Path(args.manifest).resolve()
    verif_dir = manifest_path.parent
    manifest_meta = validate_manifest_contract(manifest_path)
    maintain_manifest = verif_dir / "maintain.telic.yaml"
    if maintain_manifest.is_file():
        mtext = maintain_manifest.read_text(encoding="utf-8")
        m_reach = _extract_yaml_list_block(mtext, "min_reach")
        m_mutants = _extract_yaml_list_block(mtext, "calibration_mutants")
        if m_reach != EXPECTED_MAINTAIN_MIN_REACH:
            raise AssertionError(f"maintain.telic.yaml min_reach mismatch: expected {EXPECTED_MAINTAIN_MIN_REACH}, got {m_reach}")
        if m_mutants != EXPECTED_MUTANTS:
            raise AssertionError(f"maintain.telic.yaml calibration_mutants mismatch: expected {EXPECTED_MUTANTS}, got {m_mutants}")
    agents_bin = resolve_agents_bin(args.agents_bin)

    stage_a = run_stage_a_plugins(verif_dir, manifest_meta, agents_bin)

    telic_bin = resolve_telic_bin(args.telic_bin)
    stage_b: dict[str, Any]
    if telic_bin is not None:
        stage_b = run_stage_b_telic_cli(telic_bin, manifest_path, manifest_meta, agents_bin)
    elif args.require_telic:
        raise AssertionError("--require-telic set, but no `telic` binary found via --telic-bin, TELIC_BIN, or PATH")
    else:
        stage_b = {"status": "skipped", "reason": "external telic binary not provided (pass --telic-bin or TELIC_BIN)"}

    summary = {
        "manifest": str(manifest_path),
        "agentsBin": str(agents_bin),
        "stageA": stage_a,
        "stageB": stage_b,
    }
    if args.json:
        print(json.dumps(summary, indent=2))
    else:
        b_note = (
            f"external telic apply PASSED ({stage_b['attempts']} attempts, {stage_b['mutantsKilled']}/{len(EXPECTED_MUTANTS)} mutants)"
            if stage_b["status"] == "passed"
            else "external telic apply skipped (no TELIC_BIN)"
        )
        print(
            f"LAP Telic verification PASSED: {stage_a['mutantsKilled']}/{len(EXPECTED_MUTANTS)} mutants killed, "
            f"{len(EXPECTED_MIN_REACH)}/{len(EXPECTED_MIN_REACH)} min_reach states verified against "
            f"{agents_bin}; {b_note}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
