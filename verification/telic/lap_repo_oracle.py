#!/usr/bin/env python3
"""Independent Telic external Repository Oracle plugin (`telic.plugin/1`) for LAP maintenance.

Owned by `local-agent-protocol` (`verification/telic/`).

Grades candidate Git worktrees produced by `coding_agent.propose_patch`:
  1. Protected-path anti-tamper guard (prevents candidate from weakening Oracle/conformance/spec)
  2. Candidate Go binary build (`go build ./core-go/cmd/agents`)
  3. Live Go CLI + `agents mcp` JSON-RPC 2.0 state-machine verification (`lap_followup_oracle`)
  4. Hermetic `go test -race`
  5. Immutable baseline 25-check black-box conformance (`<oracle_repo_root>/conformance/run.py`)
  6. Docs & contracts verification (`scripts/verify-docs-and-contracts.py`)
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

VERIF_DIR = Path(__file__).resolve().parent
ORACLE_REPO_ROOT = VERIF_DIR.parents[1]
if str(VERIF_DIR) not in sys.path:
    sys.path.insert(0, str(VERIF_DIR))

import lap_followup_oracle as followup_oracle  # noqa: E402

IMPLEMENTATION_ID = "telic.plugin.lap-repo-oracle"
REVISION = "lap-repo-oracle-v1"
PLUGIN_VERSION = "telic.plugin/1"

PROTECTED_PREFIXES = (
    "verification/telic/",
    "conformance/",
    "spec/",
)
PROTECTED_EXACT = {
    "scripts/verify-docs-and-contracts.py",
}


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return f"sha256:{h.hexdigest()}"


def _is_protected_path(rel_path: str) -> bool:
    norm = rel_path.replace("\\", "/").lstrip("./")
    if norm in PROTECTED_EXACT:
        return True
    return any(norm.startswith(prefix) for prefix in PROTECTED_PREFIXES)


def _tail(text: str, limit: int = 2000) -> str:
    stripped = text.strip()
    if len(stripped) <= limit:
        return stripped
    return stripped[-limit:]


def _violated(
    law: str,
    checkpoint: str,
    code: str,
    diagnostics: str,
    extra_ce: dict[str, Any] | None = None,
) -> dict[str, Any]:
    ce: dict[str, Any] = {"driver_id": "oracle.lap_repo"}
    if extra_ce:
        ce.update(extra_ce)
    return {
        "status": "violated",
        "fingerprint": {
            "law": law,
            "checkpoint": checkpoint,
            "code": code,
        },
        "counterexample": ce,
        "diagnostics": diagnostics,
    }


def verify_lap_worktree(candidate: dict[str, Any]) -> dict[str, Any]:
    wt_raw = str(candidate.get("worktree_path") or "").strip()
    if not wt_raw:
        return _violated(
            "law.worktree_candidate",
            "input",
            "missing_worktree_path",
            "candidate payload is missing `worktree_path`",
        )
    wt_path = Path(wt_raw).resolve()
    if not wt_path.is_dir():
        return _violated(
            "law.worktree_candidate",
            "input",
            "worktree_not_found",
            f"candidate worktree directory does not exist: {wt_path}",
        )

    files_changed = [str(f) for f in (candidate.get("files_changed") or [])]
    allow_protected = os.environ.get("LAP_MAINTAIN_ALLOW_PROTECTED_EDITS", "") == "1"
    require_nonempty = os.environ.get("LAP_MAINTAIN_REQUIRE_NONEMPTY_DIFF", "0") == "1"

    if not allow_protected:
        protected_hits = [f for f in files_changed if _is_protected_path(f)]
        if protected_hits:
            return _violated(
                "law.protected_oracle_paths",
                "diff_guard",
                "protected_path_modified",
                f"candidate modified protected verification/spec files: {protected_hits}",
                {"protected_files": protected_hits},
            )

    if require_nonempty and not files_changed:
        return _violated(
            "law.nonempty_patch",
            "diff_guard",
            "empty_candidate_diff",
            "candidate produced an empty diff (no files changed)",
        )

    reached: set[str] = {"repo.patch_guard_checked"}

    sock_tmp_base = "/tmp" if os.path.isdir("/tmp") else None
    with tempfile.TemporaryDirectory(prefix="lap-ro-", dir=sock_tmp_base) as tmp_dir:
        env = followup_oracle._make_isolated_env(tmp_dir)
        built_bin = Path(tmp_dir) / "agents"

        # 1. Build candidate Go `agents` binary
        build_proc = subprocess.run(
            ["go", "build", "-o", str(built_bin), "./core-go/cmd/agents"],
            cwd=str(wt_path),
            env=env,
            capture_output=True,
            text=True,
            timeout=300,
            check=False,
        )
        if build_proc.returncode != 0 or not built_bin.is_file():
            return _violated(
                "law.go_build",
                "compile",
                "go_build_failed",
                _tail(build_proc.stderr or build_proc.stdout),
                {"exit_code": build_proc.returncode},
            )
        built_sha = _sha256_file(built_bin)
        reached.add("repo.go_built")

        # 2. Live Go CLI + `agents mcp` state-machine verification
        sm_viol, sm_reached, sm_ev = followup_oracle.probe_real_agents_state_machine(str(built_bin))
        if sm_viol is not None:
            return {
                "status": "violated",
                "fingerprint": sm_viol["fingerprint"],
                "counterexample": {
                    "driver_id": "oracle.lap_repo",
                    "stage": "state_machine_probe",
                    "built_agents_sha256": built_sha,
                },
                "diagnostics": sm_viol["diagnostics"],
            }
        reached.update(sm_reached)
        reached.add("repo.state_machine_verified")

        # 3. Go race tests
        if os.environ.get("LAP_MAINTAIN_SKIP_GO_TEST", "") != "1":
            raw_pkgs = os.environ.get("LAP_MAINTAIN_GO_TEST_PKGS", "./...").strip()
            pkgs = [p for p in raw_pkgs.replace(",", " ").split() if p] or ["./..."]
            go_proc = subprocess.run(
                ["go", "test", "-race", *pkgs],
                cwd=str(wt_path),
                env=env,
                capture_output=True,
                text=True,
                timeout=600,
                check=False,
            )
            if go_proc.returncode != 0:
                return _violated(
                    "law.go_tests",
                    "go_test_race",
                    "go_test_failed",
                    _tail(go_proc.stdout + "\n" + go_proc.stderr),
                    {"packages": pkgs, "exit_code": go_proc.returncode},
                )
        reached.add("repo.go_tests_passed")

        # 4. Immutable baseline 25-check black-box conformance suite
        if os.environ.get("LAP_MAINTAIN_SKIP_CONFORMANCE", "") != "1":
            conf_script = ORACLE_REPO_ROOT / "conformance" / "run.py"
            conf_proc = subprocess.run(
                [sys.executable, str(conf_script), str(built_bin)],
                cwd=str(ORACLE_REPO_ROOT),
                env=env,
                capture_output=True,
                text=True,
                timeout=300,
                check=False,
            )
            if conf_proc.returncode != 0:
                return _violated(
                    "law.conformance_suite",
                    "conformance_25",
                    "conformance_failed",
                    _tail(conf_proc.stdout + "\n" + conf_proc.stderr),
                    {"exit_code": conf_proc.returncode},
                )
        reached.add("repo.conformance_passed")

        # 5. Docs & contracts verification
        if os.environ.get("LAP_MAINTAIN_SKIP_CONTRACTS", "") != "1":
            contracts_script = ORACLE_REPO_ROOT / "scripts" / "verify-docs-and-contracts.py"
            c_proc = subprocess.run(
                [sys.executable, str(contracts_script), str(built_bin)],
                cwd=str(wt_path),
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            if c_proc.returncode != 0:
                return _violated(
                    "law.docs_and_contracts",
                    "verify_contracts",
                    "contracts_check_failed",
                    _tail(c_proc.stdout + "\n" + c_proc.stderr),
                    {"exit_code": c_proc.returncode},
                )
        reached.add("repo.contracts_verified")

        # 6. Python & TypeScript Workflow SDK test suites against candidate `agents` binary
        if os.environ.get("LAP_MAINTAIN_SKIP_SDKS", "") != "1":
            sdk_env = dict(env)
            sdk_env["LAP_AGENTS_BIN"] = str(built_bin)
            py_sdk_proc = subprocess.run(
                [sys.executable, "-m", "unittest", "discover", "-s", str(wt_path / "sdk" / "python"), "-p", "test_*.py", "-v"],
                cwd=str(wt_path),
                env=sdk_env,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            if py_sdk_proc.returncode != 0:
                return _violated(
                    "law.sdk_parity_suites",
                    "python_sdk",
                    "python_sdk_tests_failed",
                    _tail(py_sdk_proc.stdout + "\n" + py_sdk_proc.stderr),
                    {"exit_code": py_sdk_proc.returncode},
                )
            if shutil.which("node"):
                ts_flags = followup_oracle._node_ts_flags()
                ts_sdk_proc = subprocess.run(
                    ["node", *ts_flags, "--test", str(wt_path / "sdk" / "typescript" / "test_sdk.mjs")],
                    cwd=str(wt_path),
                    env=sdk_env,
                    capture_output=True,
                    text=True,
                    timeout=120,
                    check=False,
                )
                if ts_sdk_proc.returncode != 0:
                    return _violated(
                        "law.sdk_parity_suites",
                        "typescript_sdk",
                        "typescript_sdk_tests_failed",
                        _tail(ts_sdk_proc.stdout + "\n" + ts_sdk_proc.stderr),
                        {"exit_code": ts_sdk_proc.returncode},
                    )
        reached.add("repo.sdks_verified")

        return {
            "status": "satisfied",
            "evidence": {
                "driver_id": "oracle.lap_repo",
                "reached_states": sorted(reached),
                "diff_sha256": candidate.get("diff_sha256"),
                "files_changed": files_changed,
                "built_agents_sha256": built_sha,
                "state_machine_probe": sm_ev,
            },
        }


def handle_request(req: dict[str, Any]) -> dict[str, Any]:
    req_type = req.get("type")
    if req_type == "describe":
        return {
            "type": "manifest",
            "manifest": {
                "plugin_version": PLUGIN_VERSION,
                "implementation_id": IMPLEMENTATION_ID,
                "components": {
                    "oracle.calibrate": {"implementation_revision": REVISION},
                    "oracle.verify_lap_worktree": {"implementation_revision": REVISION},
                },
                "effects": {},
            },
        }

    if req_type == "call":
        component = req.get("component")
        inp = req.get("input") or {}
        if component == "oracle.calibrate":
            seed = int(inp.get("seed", 42))
            cases = int(inp.get("cases", 48))
            max_steps = int(inp.get("max_steps", 14))
            mutants = list(inp.get("calibration_mutants") or [])
            return {
                "type": "call_result",
                "value": followup_oracle.calibrate_mutants(seed, cases, max_steps, mutants),
            }

        if component == "oracle.verify_lap_worktree":
            candidate: dict[str, Any] = inp
            while isinstance(candidate.get("candidate"), dict):
                candidate = candidate["candidate"]
            return {"type": "call_result", "value": verify_lap_worktree(candidate)}

    return {
        "type": "defect",
        "code": "unsupported_request",
        "message": f"lap-repo-oracle does not handle request {req_type!r}",
    }


def main() -> None:
    raw = sys.stdin.read()
    req = json.loads(raw)
    resp = handle_request(req)
    sys.stdout.write(json.dumps(resp, separators=(",", ":")))
    sys.stdout.flush()


if __name__ == "__main__":
    main()
