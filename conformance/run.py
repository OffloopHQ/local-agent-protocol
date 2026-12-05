#!/usr/bin/env python3
"""Language-agnostic black-box conformance runner for LAP `agents` CLI."""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path


def run_cmd(binary: str, args: list[str], env: dict[str, str], stdin_data: str | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        [binary, *args],
        input=stdin_data,
        text=True,
        capture_output=True,
        env=env,
        timeout=15,
    )


def assert_ok(proc: subprocess.CompletedProcess, label: str) -> None:
    if proc.returncode != 0:
        raise AssertionError(f"{label} failed (rc={proc.returncode}):\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}")


def main() -> int:
    if len(sys.argv) != 2:
        print("Usage: conformance/run.py <path-to-agents-binary>", file=sys.stderr)
        return 2

    binary = sys.argv[1]
    with tempfile.TemporaryDirectory(prefix="lap-conformance-") as tmp:
        lap_home = Path(tmp) / "lap"
        skill_path = Path(tmp) / "skills" / "agents" / "SKILL.md"
        env = os.environ.copy()
        env["LAP_HOME"] = str(lap_home)
        env["LAP_SKILL_PATH"] = str(skill_path)

        # 1. --version
        p = run_cmd(binary, ["--version"], env)
        assert_ok(p, "--version")
        assert "agents" in p.stdout.lower(), f"unexpected version output: {p.stdout}"

        # 2. api list --json
        p = run_cmd(binary, ["api", "list", "--json"], env)
        assert_ok(p, "api list --json")
        catalog = json.loads(p.stdout)
        names = {m["method"] for m in catalog["methods"]}
        for required in ("turn.steer", "session.spawn", "session.adopt", "message.send", "transcript.search"):
            assert required in names, f"missing method {required} in api list"

        # 3. api describe turn.steer
        p = run_cmd(binary, ["api", "describe", "turn.steer"], env)
        assert_ok(p, "api describe turn.steer")
        desc = json.loads(p.stdout)
        assert desc["method"] == "turn.steer"
        assert "expectedTurnId" in desc["params"]

        # 4. __internal skill
        p = run_cmd(binary, ["__internal", "skill"], env)
        assert_ok(p, "__internal skill")
        assert "Local Agent Protocol" in p.stdout

        # 5. doctor --json
        p = run_cmd(binary, ["doctor", "--json"], env)
        assert_ok(p, "doctor --json")
        doc = json.loads(p.stdout)
        assert doc["protocolVersion"] == "0.1"
        assert isinstance(doc["drivers"], list) and len(doc["drivers"]) >= 3

        # 6. init --dry-run must NOT create state.db
        p = run_cmd(binary, ["init", "--dry-run"], env)
        assert_ok(p, "init --dry-run")
        assert not (lap_home / "state.db").exists(), "init --dry-run must not create state.db"

        # 7. init creates ONLY state.db inside LAP_HOME (lazy creation) + skill stub
        p = run_cmd(binary, ["init"], env)
        assert_ok(p, "init")
        assert (lap_home / "state.db").exists(), "init must create state.db"
        entries = {e.name for e in lap_home.iterdir() if not e.name.startswith("state.db-")}
        assert entries == {"state.db"}, f"lazy creation violated; unexpected entries: {entries}"
        assert skill_path.exists(), "init must write Skill stub"
        assert "agents __internal skill" in skill_path.read_text()

        # 8. ls --json on fresh store
        p = run_cmd(binary, ["ls", "--json"], env)
        assert_ok(p, "ls --json")
        ls_out = json.loads(p.stdout)
        assert ls_out["sessions"] == []

        # 9. mcp initialize + notifications/initialized + tools/list over stdio
        proc = subprocess.Popen(
            [binary, "mcp"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        assert proc.stdin is not None and proc.stdout is not None
        proc.stdin.write(
            json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "conformance", "version": "0.1"}}})
            + "\n"
        )
        proc.stdin.flush()
        init_line = proc.stdout.readline()
        assert init_line.strip(), f"empty MCP initialize response; stderr={proc.stderr.read() if proc.stderr else ''}"
        init_resp = json.loads(init_line)
        assert init_resp["id"] == 1 and "serverInfo" in init_resp["result"]

        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}) + "\n")
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}) + "\n")
        proc.stdin.flush()
        tools_line = proc.stdout.readline()
        assert tools_line.strip(), "empty MCP tools/list response"
        tools_resp = json.loads(tools_line)
        assert tools_resp["id"] == 2
        tools = tools_resp["result"]["tools"]
        assert 7 <= len(tools) <= 10, f"expected compact MCP tool surface (7-10), got {len(tools)}"
        proc.stdin.close()
        proc.wait(timeout=5)

    print("LAP v0.1 conformance: ALL 9 CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
