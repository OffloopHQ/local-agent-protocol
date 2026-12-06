#!/usr/bin/env python3
"""Language-agnostic black-box conformance runner for LAP `agents` CLI (16 checks)."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def run_cmd(
    binary: str,
    args: list[str],
    env: dict[str, str],
    stdin_data: str | None = None,
    cwd: str | None = None,
    timeout: int = 20,
) -> subprocess.CompletedProcess:
    return subprocess.run(
        [binary, *args],
        input=stdin_data,
        text=True,
        capture_output=True,
        env=env,
        cwd=cwd,
        timeout=timeout,
    )


def assert_ok(proc: subprocess.CompletedProcess, label: str) -> None:
    if proc.returncode != 0:
        raise AssertionError(
            f"{label} failed (rc={proc.returncode}):\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )


def init_temp_git_repo(repo_dir: Path) -> None:
    repo_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-b", "main"], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@lap.local"], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "LAP Conformance"], cwd=repo_dir, check=True, capture_output=True)
    (repo_dir / "README.md").write_text("# Conformance Repo\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo_dir, check=True, capture_output=True)


def main() -> int:
    if len(sys.argv) != 2:
        print("Usage: conformance/run.py <path-to-agents-binary>", file=sys.stderr)
        return 2

    binary = str(Path(sys.argv[1]).resolve())
    repo_root = Path(__file__).resolve().parent.parent

    with tempfile.TemporaryDirectory(prefix="lap-conformance-") as tmp:
        tmp_path = Path(tmp)
        lap_home = tmp_path / "lap"
        skill_path = tmp_path / "skills" / "agents" / "SKILL.md"
        codex_home = tmp_path / "codex_home"
        claude_home = tmp_path / "claude_home"
        claude_appsupport = tmp_path / "claude_appsupport"
        gemini_home = tmp_path / "gemini_home"
        opencode_home = tmp_path / "opencode_home"
        for d in (codex_home, claude_home, claude_appsupport, gemini_home, opencode_home):
            d.mkdir(parents=True, exist_ok=True)

        env = os.environ.copy()
        env["LAP_HOME"] = str(lap_home)
        env["LAP_SKILL_PATH"] = str(skill_path)
        env["CODEX_HOME"] = str(codex_home)
        env["LAP_CLAUDE_HOME"] = str(claude_home)
        env["LAP_CLAUDE_APPSUPPORT"] = str(claude_appsupport)
        env["LAP_GEMINI_HOME"] = str(gemini_home)
        env["LAP_OPENCODE_DATA_DIR"] = str(opencode_home)
        env["LAP_DISABLE_LIVE_CLI_PROBE"] = "1"

        # 1. --version
        p = run_cmd(binary, ["--version"], env)
        assert_ok(p, "check 1: --version")
        assert "agents" in p.stdout.lower()

        # 2. api list --json
        p = run_cmd(binary, ["api", "list", "--json"], env)
        assert_ok(p, "check 2: api list --json")
        catalog = json.loads(p.stdout)
        names = {m["method"] for m in catalog["methods"]}
        for required in ("turn.steer", "session.spawn", "session.adopt", "message.send", "transcript.search"):
            assert required in names, f"missing method {required}"

        # 3. api describe turn.steer
        p = run_cmd(binary, ["api", "describe", "turn.steer"], env)
        assert_ok(p, "check 3: api describe turn.steer")
        desc = json.loads(p.stdout)
        assert desc["method"] == "turn.steer" and "expectedTurnId" in desc["params"]

        # 4. __internal skill
        p = run_cmd(binary, ["__internal", "skill"], env)
        assert_ok(p, "check 4: __internal skill")
        assert "Local Agent Protocol" in p.stdout

        # 5. doctor --json
        p = run_cmd(binary, ["doctor", "--json"], env)
        assert_ok(p, "check 5: doctor --json")
        doc = json.loads(p.stdout)
        assert doc["protocolVersion"] == "0.1"
        assert isinstance(doc["drivers"], list) and len(doc["drivers"]) >= 3

        # 6. init --dry-run must NOT create state.db
        p = run_cmd(binary, ["init", "--dry-run"], env)
        assert_ok(p, "check 6: init --dry-run")
        assert not (lap_home / "state.db").exists()

        # 7. init creates ONLY state.db inside LAP_HOME (lazy creation) + skill stub
        p = run_cmd(binary, ["init"], env)
        assert_ok(p, "check 7: init")
        assert (lap_home / "state.db").exists()
        entries = {e.name for e in lap_home.iterdir() if not e.name.startswith("state.db-")}
        assert entries == {"state.db"}, f"lazy creation violated: {entries}"
        assert skill_path.exists() and "agents skill" in skill_path.read_text()

        # 8. ls --json on fresh empty isolated environment
        p = run_cmd(binary, ["ls", "--json"], env)
        assert_ok(p, "check 8: ls --json")
        assert json.loads(p.stdout)["sessions"] == []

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
            json.dumps({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"protocolVersion": "2025-11-25", "capabilities": {}, "clientInfo": {"name": "conformance", "version": "0.1"}},
            }) + "\n"
        )
        proc.stdin.flush()
        init_resp = json.loads(proc.stdout.readline())
        assert init_resp["id"] == 1 and "serverInfo" in init_resp["result"]
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}) + "\n")
        proc.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}) + "\n")
        proc.stdin.flush()
        tools_resp = json.loads(proc.stdout.readline())
        tools = tools_resp["result"]["tools"]
        assert 7 <= len(tools) <= 10, f"expected compact MCP tool surface (7-10), got {len(tools)}"
        proc.stdin.close()
        proc.wait(timeout=5)

        # 10. Milestone 1: Drop Claude + Codex fixtures -> ls --all, search, inspect slice, handoff
        claude_proj = claude_home / "projects" / "-tmp-demo"
        claude_proj.mkdir(parents=True, exist_ok=True)
        shutil.copy(repo_root / "conformance/fixtures/sample-claude.jsonl", claude_proj / "ses_demo_claude.jsonl")

        codex_sess = codex_home / "sessions" / "2026" / "12" / "05"
        codex_sess.mkdir(parents=True, exist_ok=True)
        shutil.copy(repo_root / "conformance/fixtures/sample-codex.jsonl", codex_sess / "rollout-demo.jsonl")

        p = run_cmd(binary, ["ls", "--all", "--json"], env)
        assert_ok(p, "check 10a: ls --all --json")
        uris = {s["sessionUri"] for s in json.loads(p.stdout)["sessions"]}
        assert "lap://claude-code/ses_demo_claude" in uris, f"missing claude session: {uris}"
        assert "lap://codex/thr_demo_codex" in uris, f"missing codex session: {uris}"

        p = run_cmd(binary, ["search", "mutex", "--json"], env)
        assert_ok(p, "check 10b: search mutex")
        hits = json.loads(p.stdout)["hits"]
        assert len(hits) >= 1 and any(h["sessionUri"] == "lap://codex/thr_demo_codex" for h in hits)

        p = run_cmd(binary, ["inspect", "lap://codex/thr_demo_codex", "--view", "slice", "--json"], env)
        assert_ok(p, "check 10c: inspect slice")
        assert len(json.loads(p.stdout)["events"]) >= 1

        p = run_cmd(binary, ["handoff", "lap://claude-code/ses_demo_claude", "--to", "codex", "--json"], env)
        assert_ok(p, "check 10d: handoff")
        pkt = json.loads(p.stdout)
        assert pkt["sourceUri"] == "lap://claude-code/ses_demo_claude" and pkt["targetDriver"] == "codex"

        # 11. Milestone 3: Clean worktree auto-prune on stop
        git_repo = tmp_path / "demo-repo"
        init_temp_git_repo(git_repo)
        p = run_cmd(binary, ["spawn", "--driver", "mock", "--cwd", str(git_repo), "--worktree", "--prompt", "clean check", "--json"], env)
        assert_ok(p, "check 11a: spawn clean worktree")
        clean_spawn = json.loads(p.stdout)
        p = run_cmd(binary, ["stop", clean_spawn["sessionUri"], "--cleanup", "auto", "--json"], env)
        assert_ok(p, "check 11b: stop clean worktree")
        clean_stop = json.loads(p.stdout)
        assert clean_stop["pruned"] is True and clean_stop["worktreeArtifact"] is None

        # 12. Milestone 3: Dirty worktree preservation on stop
        p = run_cmd(binary, ["spawn", "--driver", "mock", "--cwd", str(git_repo), "--worktree", "--prompt", "[write:fix.txt:hello-lap]", "--json"], env)
        assert_ok(p, "check 12a: spawn dirty worktree")
        dirty_spawn = json.loads(p.stdout)
        p = run_cmd(binary, ["stop", dirty_spawn["sessionUri"], "--cleanup", "auto", "--json"], env)
        assert_ok(p, "check 12b: stop dirty worktree")
        dirty_stop = json.loads(p.stdout)
        assert dirty_stop["pruned"] is False and dirty_stop["worktreeArtifact"] is not None
        assert "fix.txt" in dirty_stop["worktreeArtifact"]["changedFiles"]

        # 13. Milestone 2: Background .sock Peer UDS mid-turn steer (accepted_in_turn + rejected_turn_ended)
        p = run_cmd(binary, ["spawn", "--driver", "mock", "--bg", "--cwd", str(git_repo), "--prompt", "[sleep:600ms] long task", "--json"], env)
        assert_ok(p, "check 13a: spawn --bg .sock peer")
        bg_info = json.loads(p.stdout)
        bg_uri = bg_info["sessionUri"]
        bg_turn = bg_info["turnId"]
        assert bg_turn, f"expected active turnId in bg spawn: {bg_info}"
        assert Path(bg_info["socketPath"]).exists(), "expected .sock file to exist"

        p = run_cmd(binary, ["steer", bg_uri, "focus on edge cases", "--turn", bg_turn, "--strategy", "inject", "--json"], env)
        assert_ok(p, "check 13b: live mid-turn steer over .sock")
        steer_ok = json.loads(p.stdout)
        assert steer_ok["deliveryStatus"] == "accepted_in_turn", f"unexpected steer receipt: {steer_ok}"

        time.sleep(0.75)
        p = run_cmd(binary, ["steer", bg_uri, "too late", "--turn", bg_turn, "--strategy", "inject", "--json"], env)
        assert_ok(p, "check 13c: stale turn steer rejection")
        steer_late = json.loads(p.stdout)
        assert steer_late["deliveryStatus"] == "rejected_turn_ended", f"expected rejected_turn_ended: {steer_late}"

        p = run_cmd(binary, ["stop", bg_uri, "--json"], env)
        assert_ok(p, "check 13d: stop bg .sock peer")

        # 13e. CLI `agents wait` on completed session returns output cleanly
        p = run_cmd(binary, ["wait", bg_uri, "--timeout", "5s", "--json"], env)
        assert_ok(p, "check 13e: agents wait")
        wait_out = json.loads(p.stdout)
        assert wait_out["timedOut"] is False and wait_out["session"]["sessionUri"] == bg_uri

        # 14. Milestone 2: Mailbox + Claude hook-check bridge
        p = run_cmd(binary, ["send", "lap://claude-code/ses_hook_demo", "Please review PR #42", "--delivery", "mailbox", "--json"], env)
        assert_ok(p, "check 14a: send to mailbox")
        assert json.loads(p.stdout)["deliveryActual"] == "queued_mailbox"

        hook_payload = json.dumps({"session_id": "ses_hook_demo", "cwd": str(git_repo), "hook_event_name": "UserPromptSubmit"})
        p = run_cmd(binary, ["hook-check"], env, stdin_data=hook_payload)
        assert_ok(p, "check 14b: hook-check")
        hook_out = json.loads(p.stdout)
        assert "PR #42" in hook_out["hookSpecificOutput"]["additionalContext"]

        # 15. Milestone 3: Deterministic gate + CSV workflow fanout
        csv_file = tmp_path / "targets.csv"
        csv_file.write_text("id,file\nauth,pkg/auth.go\nbilling,pkg/billing.go\n", encoding="utf-8")
        p = run_cmd(
            binary,
            [
                "workflow", "fanout",
                "--csv", str(csv_file),
                "--id-column", "id",
                "--driver", "mock",
                "--cwd", str(git_repo),
                "--prompt", "Audit {file}",
                "--gate", "true",
                "--json",
            ],
            env,
        )
        assert_ok(p, "check 15: workflow fanout over CSV with gate")
        fo = json.loads(p.stdout)
        assert fo["total"] == 2 and fo["succeeded"] == 2 and fo["failed"] == 0

        # 16. Milestone 3: Python Code-Driven Workflow SDK via `agents workflow run`
        wf_script = tmp_path / "demo_wf.py"
        wf_script.write_text(
            "import asyncio, json\n"
            "from lap_workflow import phase, agent, parallel\n"
            "async def main():\n"
            "    with phase('Parallel Mock Review'):\n"
            "        res = await parallel(['a.go', 'b.go'], lambda f: agent(f'Review {f}', driver='mock'))\n"
            "    print(json.dumps({'count': len(res), 'items': res}))\n"
            "asyncio.run(main())\n",
            encoding="utf-8",
        )
        p = run_cmd(binary, ["workflow", "run", str(wf_script), "--json"], env, cwd=str(repo_root))
        assert_ok(p, "check 16: agents workflow run python SDK")
        wf_out = json.loads(p.stdout)
        assert wf_out.get("ok") is True or wf_out.get("count") == 2 or "a.go" in p.stdout

        # 17. Agent Onboarding: top-level `agents skill` + `agents setup --dry-run --all --json`
        p = run_cmd(binary, ["skill"], env)
        assert_ok(p, "check 17a: agents skill full guide")
        assert "Local Agent Protocol" in p.stdout and "agents ls" in p.stdout

        p = run_cmd(binary, ["setup", "--dry-run", "--all", "--json"], env)
        assert_ok(p, "check 17b: agents setup --dry-run --all")
        setup_out = json.loads(p.stdout)
        targets = {a["target"] for a in setup_out["actions"]}
        assert setup_out["dryRun"] is True and {"state-db", "agents-skill", "claude-mcp", "codex-mcp"}.issubset(targets)

        # 18. Root --output json contract + update/version commands (Charm Fang bypass check)
        p = run_cmd(binary, ["doctor", "--output", "json"], env)
        assert_ok(p, "check 18a: root --output json")
        doc = json.loads(p.stdout)
        assert doc["protocolVersion"] == "0.1"

        p = run_cmd(binary, ["update", "--help"], env)
        assert_ok(p, "check 18b: agents update --help")
        assert "--check" in p.stdout

        p = run_cmd(binary, ["--version"], env)
        assert_ok(p, "check 18c: agents --version")
        assert "0.1" in p.stdout

    print("LAP v0.1 conformance: ALL 18 CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
