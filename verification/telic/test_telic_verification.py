#!/usr/bin/env python3
"""Project-level regression tests for LAP's Telic behavioral verification contract (`verification/telic/`)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

VERIF_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(VERIF_DIR))

import lap_followup_oracle as oracle  # noqa: E402
import lap_repo_oracle as repo_oracle  # noqa: E402
import run as runner  # noqa: E402


class TestLAPTelicVerification(unittest.TestCase):
    def test_manifest_and_plugin_descriptors(self) -> None:
        meta = runner.validate_manifest_contract(VERIF_DIR / "telic.yaml")
        self.assertEqual(len(meta["min_reach"]), 18)
        self.assertEqual(len(meta["calibration_mutants"]), 17)

        maintain_text = (VERIF_DIR / "maintain.telic.yaml").read_text(encoding="utf-8")
        self.assertIn('manifest_version: "telic.manifest/1"', maintain_text)
        self.assertIn("independent_binding: true", maintain_text)
        self.assertIn("dispatch: on_scope_commit", maintain_text)
        self.assertIn("oracle.verify_lap_worktree", maintain_text)
        self.assertEqual(
            runner._extract_yaml_list_block(maintain_text, "min_reach"),
            runner.EXPECTED_MAINTAIN_MIN_REACH,
        )
        self.assertEqual(
            runner._extract_yaml_list_block(maintain_text, "calibration_mutants"),
            runner.EXPECTED_MUTANTS,
        )

        env = dict(os.environ)
        cand = runner.invoke_plugin(VERIF_DIR / "lap_followup_candidate.py", {"type": "describe"}, env)
        orac = runner.invoke_plugin(VERIF_DIR / "lap_followup_oracle.py", {"type": "describe"}, env)
        repo_orac = runner.invoke_plugin(VERIF_DIR / "lap_repo_oracle.py", {"type": "describe"}, env)
        self.assertEqual(cand["type"], "manifest")
        self.assertEqual(orac["type"], "manifest")
        self.assertEqual(repo_orac["type"], "manifest")
        self.assertEqual(cand["manifest"]["implementation_id"], "telic.plugin.lap-followup-candidate")
        self.assertEqual(orac["manifest"]["implementation_id"], "telic.plugin.lap-followup-oracle")
        self.assertEqual(repo_orac["manifest"]["implementation_id"], "telic.plugin.lap-repo-oracle")

    def test_calibration_kills_all_seventeen_mutants_and_shrinks(self) -> None:
        agents_bin = runner.resolve_agents_bin(None)
        prev = os.environ.get("LAP_AGENTS_BIN")
        os.environ["LAP_AGENTS_BIN"] = str(agents_bin)
        try:
            resp = oracle.handle_request(
                {
                    "type": "call",
                    "component": "oracle.calibrate",
                    "input": {
                        "seed": 42,
                        "cases": 48,
                        "max_steps": 14,
                        "calibration_mutants": list(oracle.ALL_CALIBRATION_MUTANTS),
                    },
                }
            )
        finally:
            if prev is None:
                os.environ.pop("LAP_AGENTS_BIN", None)
            else:
                os.environ["LAP_AGENTS_BIN"] = prev
        val = resp["value"]
        self.assertEqual(val["survived"], [])
        self.assertEqual(val["killed"], oracle.ALL_CALIBRATION_MUTANTS)

        # Verify deterministic shrinking preserves exact fingerprint on a failing policy
        bad_policy = oracle.reference_policy()
        bad_policy["auto_subscribe_on_delegation"] = False
        verdict = oracle.run_verification(bad_policy, seed=42, cases=16, max_steps=14, mutant=None, run_live_probe=False)
        self.assertEqual(verdict["status"], "violated")
        self.assertEqual(verdict["fingerprint"]["law"], "law.authorized_delegation_auto_subscribes_and_acks")
        self.assertEqual(verdict["counterexample"]["shrunk_steps"], 1)

    def test_repo_oracle_blocks_protected_path_tampering(self) -> None:
        with tempfile.TemporaryDirectory(prefix="lap-repo-guard-") as tmp_dir:
            verdict = repo_oracle.verify_lap_worktree(
                {
                    "worktree_path": tmp_dir,
                    "files_changed": ["verification/telic/lap_followup_oracle.py"],
                    "diff_sha256": "sha256:" + "0" * 64,
                }
            )
            self.assertEqual(verdict["status"], "violated")
            self.assertEqual(verdict["fingerprint"]["law"], "law.protected_oracle_paths")
            self.assertEqual(verdict["fingerprint"]["code"], "protected_path_modified")

    def test_bounded_convergence_and_real_agents_blackbox_isolation(self) -> None:
        agents_bin = runner.resolve_agents_bin(None)
        with tempfile.TemporaryDirectory(prefix="lap-host-isolation-") as fake_home:
            env = dict(os.environ)
            env["HOME"] = fake_home
            env["LAP_AGENTS_BIN"] = str(agents_bin)
            env.pop("TELIC_BIN", None)
            proc = subprocess.run(
                [sys.executable, str(VERIF_DIR / "run.py"), "--agents-bin", str(agents_bin), "--json"],
                capture_output=True,
                text=True,
                env=env,
                timeout=120,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, f"run.py failed:\nstdout={proc.stdout}\nstderr={proc.stderr}")
            summary = json.loads(proc.stdout)
            self.assertEqual(summary["stageA"]["status"], "passed")
            self.assertEqual(summary["stageA"]["mutantsKilled"], 17)
            self.assertEqual(summary["stageA"]["mutantsSurvived"], 0)
            for tag in runner.EXPECTED_MIN_REACH:
                self.assertIn(tag, summary["stageA"]["reachedStates"])
            # Hermetic isolation guarantee: host ~/.agents must NEVER be created/touched by the probe.
            self.assertFalse(
                (Path(fake_home) / ".agents").exists(),
                "probe must isolate LAP_HOME and never touch host ~/.agents",
            )

    def test_fails_closed_on_dishonest_or_missing_agents_binary(self) -> None:
        with tempfile.TemporaryDirectory(prefix="lap-broken-probe-") as tmp_dir:
            bad_stub = Path(tmp_dir) / "broken_agents.py"
            runner.write_broken_agents_stub(bad_stub)

            env = dict(os.environ)
            env["LAP_AGENTS_BIN"] = str(bad_stub)
            v_bad = runner.invoke_plugin(
                VERIF_DIR / "lap_followup_oracle.py",
                {
                    "type": "call",
                    "component": "oracle.verify_lap_followup",
                    "input": {"candidate": {"policy": oracle.reference_policy()}, "seed": 42, "cases": 8, "max_steps": 10},
                },
                env,
            )["value"]
            self.assertEqual(v_bad["status"], "violated")
            self.assertEqual(v_bad["fingerprint"]["code"], "unexpected_delivery_actual")

            env["LAP_AGENTS_BIN"] = str(Path(tmp_dir) / "nonexistent-agents")
            v_missing = runner.invoke_plugin(
                VERIF_DIR / "lap_followup_oracle.py",
                {
                    "type": "call",
                    "component": "oracle.verify_lap_followup",
                    "input": {"candidate": {"policy": oracle.reference_policy()}, "seed": 42, "cases": 8, "max_steps": 10},
                },
                env,
            )["value"]
            self.assertEqual(v_missing["status"], "violated")
            self.assertEqual(v_missing["fingerprint"]["code"], "agents_binary_not_found")

    def test_external_telic_cli_apply_when_available(self) -> None:
        telic_bin = runner.resolve_telic_bin(None)
        if telic_bin is None:
            self.skipTest("TELIC_BIN / `telic` CLI not installed in this environment")
        agents_bin = runner.resolve_agents_bin(None)
        meta = runner.validate_manifest_contract(VERIF_DIR / "telic.yaml")
        res = runner.run_stage_b_telic_cli(telic_bin, VERIF_DIR / "telic.yaml", meta, agents_bin)
        self.assertEqual(res["status"], "passed")
        self.assertEqual(res["outcome"], "completed")
        self.assertEqual(res["attempts"], 2)
        self.assertEqual(res["mutantsKilled"], 17)
        self.assertTrue(res["independentBinding"])
        self.assertTrue(res["failClosedChecked"])


if __name__ == "__main__":
    unittest.main()
