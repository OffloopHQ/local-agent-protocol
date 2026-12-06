#!/usr/bin/env python3
"""Language-agnostic black-box conformance runner for LAP `agents` CLI & MCP stdio server (25 checks)."""

import base64
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any


# Valid 1x1 red PNG (67 bytes), generated programmatically without committing binary fixtures.
PNG_1X1_B64 = (
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)
PNG_1X1_BYTES = base64.b64decode(PNG_1X1_B64)

EXPECTED_CORE_MCP_TOOLS = {
    "agents_list",
    "sessions_search",
    "session_read",
    "agent_wait",
    "agent_spawn",
    "agent_send",
    "agent_stop",
}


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


class MCPStdioClient:
    """Minimal JSON-RPC 2.0 stdio client for `agents mcp` subprocess E2E testing."""

    def __init__(self, binary: str, args: list[str], env: dict[str, str]) -> None:
        self._proc = subprocess.Popen(
            [binary, *args],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        assert self._proc.stdin is not None and self._proc.stdout is not None
        self._next_id = 1

    def __enter__(self) -> "MCPStdioClient":
        init_res = self.request(
            "initialize",
            {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "lap-conformance", "version": "0.1"},
            },
        )
        assert "serverInfo" in init_res, f"missing serverInfo in initialize result: {init_res}"
        self.notify("notifications/initialized", {})
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        if self._proc.stdin and not self._proc.stdin.closed:
            self._proc.stdin.close()
        try:
            self._proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self._proc.kill()
            self._proc.wait(timeout=5)

    def notify(self, method: str, params: dict[str, Any]) -> None:
        assert self._proc.stdin is not None
        msg = {"jsonrpc": "2.0", "method": method, "params": params}
        self._proc.stdin.write(json.dumps(msg) + "\n")
        self._proc.stdin.flush()

    def request(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        assert self._proc.stdin is not None and self._proc.stdout is not None
        req_id = self._next_id
        self._next_id += 1
        msg: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            msg["params"] = params
        self._proc.stdin.write(json.dumps(msg) + "\n")
        self._proc.stdin.flush()

        while True:
            line = self._proc.stdout.readline()
            if not line:
                stderr_text = self._proc.stderr.read() if self._proc.stderr else ""
                raise AssertionError(f"MCP server closed stdout while waiting for {method} (id={req_id}). stderr:\n{stderr_text}")
            line = line.strip()
            if not line:
                continue
            resp = json.loads(line)
            # Skip server-initiated notifications (e.g. notifications/progress).
            if "id" not in resp:
                continue
            if resp["id"] != req_id:
                continue
            if "error" in resp and resp["error"] is not None:
                raise AssertionError(f"MCP JSON-RPC error for {method}: {resp['error']}")
            return resp["result"]

    def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        return self.request("tools/call", {"name": name, "arguments": arguments or {}})


def tool_text(result: dict[str, Any]) -> str:
    parts = [c.get("text", "") for c in result.get("content", []) if c.get("type") == "text"]
    return "\n".join(parts)


def create_antigravity_app_fixture(gemini_home: Path, conv_id: str) -> None:
    """Create a realistic Antigravity App fixture with SQLite DB, idle tail transcript, and 1x1 PNG."""
    app_root = gemini_home / "antigravity"
    conv_dir = app_root / "brain" / conv_id
    logs_dir = conv_dir / ".system_generated" / "logs"
    evidence_dir = conv_dir / "browser_evidence"
    logs_dir.mkdir(parents=True, exist_ok=True)
    evidence_dir.mkdir(parents=True, exist_ok=True)

    now_ms = int(time.time() * 1000)
    past_sec = time.time() - 15  # > 3s quiet so PLANNER_RESPONSE tail resolves to status=idle
    past_ms = int(past_sec * 1000)

    transcript_path = logs_dir / "transcript.jsonl"
    transcript_lines = [
        json.dumps({
            "type": "USER_INPUT",
            "step_index": 1,
            "created_at": past_ms - 5000,
            "content": "Capture screenshot of the dashboard banner and verify layout.",
        }),
        json.dumps({
            "type": "PLANNER_RESPONSE",
            "step_index": 2,
            "created_at": past_ms - 3000,
            "content": "Inspecting banner component now.",
            "tool_calls": [
                {
                    "name": "read_file",
                    "args": {"file_path": "/tmp/demo-ag/pkg/ui/banner.go"},
                }
            ],
        }),
        json.dumps({
            "type": "GENERIC",
            "step_index": 3,
            "created_at": past_ms - 2000,
            "status": "OK",
            "content": "Read pkg/ui/banner.go successfully.",
        }),
        json.dumps({
            "type": "PLANNER_RESPONSE",
            "step_index": 4,
            "created_at": past_ms,
            "content": "Captured dashboard screenshot and verified banner layout is aligned.",
        }),
    ]
    transcript_path.write_text("\n".join(transcript_lines) + "\n", encoding="utf-8")
    os.utime(transcript_path, (past_sec, past_sec))

    # Write valid 1x1 PNG artifact and markdown artifact.
    (evidence_dir / "screenshot.png").write_bytes(PNG_1X1_BYTES)
    (conv_dir / "walkthrough.md").write_text("# Banner Walkthrough\n\nVerified screenshot alignment.\n", encoding="utf-8")

    # Create conversation_summaries.db with not_fully_idle=1 + CASCADE_RUN_STATUS_RUNNING
    # so the indexer must inspect transcript tail and derive status=idle, ownership=observed.
    db_path = app_root / "conversation_summaries.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            """
            CREATE TABLE conversation_summaries (
                conversation_id TEXT PRIMARY KEY,
                title TEXT,
                preview TEXT,
                last_modified_time INTEGER,
                workspace_uris TEXT,
                status TEXT,
                source TEXT,
                project_id TEXT,
                agent_name TEXT,
                parent_conversation_id TEXT,
                not_fully_idle INTEGER,
                killed INTEGER
            )
            """
        )
        conn.execute(
            """
            INSERT INTO conversation_summaries (
                conversation_id, title, preview, last_modified_time, workspace_uris,
                status, source, project_id, agent_name, parent_conversation_id,
                not_fully_idle, killed
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                conv_id,
                "Dashboard Banner Screenshot",
                "Captured dashboard screenshot and verified banner layout.",
                now_ms - 10_000,
                json.dumps(["file:///tmp/demo-ag"]),
                "CASCADE_RUN_STATUS_RUNNING",
                "app",
                "proj-demo",
                "antigravity",
                "",
                1,
                0,
            ),
        )
        conn.commit()
    finally:
        conn.close()


def create_codex_sqlite_and_malformed_fixture(codex_home: Path, thread_id: str) -> None:
    """Create Codex state_5.sqlite + loaded-threads.json + JSONL with malformed/truncated lines."""
    sess_dir = codex_home / "sessions" / "2026" / "12" / "05"
    sess_dir.mkdir(parents=True, exist_ok=True)
    rollout_path = sess_dir / f"rollout-{thread_id}.jsonl"

    lines = [
        json.dumps({
            "type": "session_meta",
            "timestamp": "2026-12-05T11:00:00Z",
            "payload": {
                "id": thread_id,
                "cwd": "/tmp/demo-codex-sqlite",
                "git": {"branch": "feat/sqlite-sync", "repository_url": "https://example.com/demo.git"},
            },
        }),
        '{"type":"response_item","payload":{"truncated_without_closing_brace": true',
        "NOT-EVEN-JSON-AT-ALL",
        json.dumps({
            "type": "response_item",
            "timestamp": "2026-12-05T11:00:05Z",
            "payload": {
                "type": "function_call",
                "id": "call_1",
                "name": "apply_patch",
                "arguments": json.dumps({"file_path": "pkg/sync/codex_wal.go"}),
            },
        }),
        json.dumps({
            "type": "response_item",
            "timestamp": "2026-12-05T11:00:08Z",
            "payload": {
                "role": "assistant",
                "content": [
                    {
                        "type": "output_text",
                        "text": "Verified kestrel_sqlite_codex_token WAL checkpoint recovery in pkg/sync/codex_wal.go.",
                    }
                ],
            },
        }),
    ]
    rollout_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    # Write loaded-threads.json so this thread appears attached/idle.
    daemon_dir = codex_home / "app-server-daemon"
    daemon_dir.mkdir(parents=True, exist_ok=True)
    (daemon_dir / "loaded-threads.json").write_text(json.dumps([thread_id]), encoding="utf-8")

    now_ms = int(time.time() * 1000)
    db_path = codex_home / "state_5.sqlite"
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            """
            CREATE TABLE threads (
                id TEXT PRIMARY KEY,
                rollout_path TEXT,
                cwd TEXT,
                title TEXT,
                archived INTEGER,
                git_branch TEXT,
                git_origin_url TEXT,
                agent_path TEXT,
                source TEXT,
                originator TEXT,
                thread_source TEXT,
                updated_at_ms INTEGER,
                updated_at INTEGER,
                preview TEXT
            )
            """
        )
        conn.execute(
            """
            INSERT INTO threads (
                id, rollout_path, cwd, title, archived, git_branch, git_origin_url,
                agent_path, source, originator, thread_source, updated_at_ms, updated_at, preview
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                thread_id,
                str(rollout_path),
                "/tmp/demo-codex-sqlite",
                "Codex WAL Recovery",
                0,
                "feat/sqlite-sync",
                "https://example.com/demo.git",
                "",
                "cli",
                "codex-cli",
                "cli",
                now_ms,
                now_ms,
                "Verified kestrel_sqlite_codex_token WAL checkpoint recovery.",
            ),
        )
        conn.commit()
    finally:
        conn.close()


def create_claude_sidechain_fixture(claude_home: Path, subagent_id: str) -> None:
    """Create a Claude Code sidechain subagent JSONL (isSidechain: true)."""
    sub_dir = claude_home / "projects" / "-tmp-demo" / "subagents"
    sub_dir.mkdir(parents=True, exist_ok=True)
    sub_path = sub_dir / f"{subagent_id}.jsonl"
    lines = [
        json.dumps({
            "type": "user",
            "uuid": "su1",
            "sessionId": subagent_id,
            "cwd": "/tmp/demo",
            "gitBranch": "main",
            "isSidechain": True,
            "agentName": "security-reviewer",
            "timestamp": "2026-12-05T10:02:00Z",
            "message": {"role": "user", "content": "Review token rotation helper for race conditions"},
        }),
        json.dumps({
            "type": "assistant",
            "uuid": "sa1",
            "parentUuid": "su1",
            "sessionId": subagent_id,
            "cwd": "/tmp/demo",
            "isSidechain": True,
            "agentName": "security-reviewer",
            "timestamp": "2026-12-05T10:02:04Z",
            "message": {
                "role": "assistant",
                "content": [{"type": "text", "text": "Sidechain audit complete: recommend atomic CAS lock."}],
            },
        }),
    ]
    sub_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def create_opencode_sqlite_fixture(opencode_home: Path, session_id: str) -> None:
    """Create an OpenCode opencode.db SQLite fixture matching opencode_sync.go schema."""
    opencode_home.mkdir(parents=True, exist_ok=True)
    db_path = opencode_home / "opencode.db"
    now_ms = int(time.time() * 1000)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            """
            CREATE TABLE session_v2 (
                id TEXT PRIMARY KEY,
                parent_id TEXT,
                directory TEXT,
                title TEXT,
                model TEXT,
                time_updated INTEGER,
                time_created INTEGER,
                time_archived INTEGER
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE session_message (
                id TEXT PRIMARY KEY,
                session_id TEXT,
                type TEXT,
                seq INTEGER,
                time_created INTEGER,
                data TEXT
            )
            """
        )
        conn.execute(
            """
            INSERT INTO session_v2 (
                id, parent_id, directory, title, model, time_updated, time_created, time_archived
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                session_id,
                "",
                "/tmp/demo-opencode",
                "OpenCode Cache Invalidation",
                "claude-sonnet-4",
                now_ms,
                now_ms - 5000,
                0,
            ),
        )
        conn.execute(
            "INSERT INTO session_message (id, session_id, type, seq, time_created, data) VALUES (?, ?, ?, ?, ?, ?)",
            (
                "msg_oc_1",
                session_id,
                "user",
                1,
                now_ms - 4000,
                json.dumps({"text": "Fix stale cache invalidation key in opencode_cache_sentinel"}),
            ),
        )
        conn.execute(
            "INSERT INTO session_message (id, session_id, type, seq, time_created, data) VALUES (?, ?, ?, ?, ?, ?)",
            (
                "msg_oc_2",
                session_id,
                "assistant",
                2,
                now_ms - 2000,
                json.dumps({"parts": [{"text": "Updated cache key versioning for opencode_cache_sentinel."}]}),
            ),
        )
        conn.commit()
    finally:
        conn.close()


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
        env["LAP_ANTIGRAVITY_HOME"] = str(gemini_home)
        env["LAP_OPENCODE_DATA_DIR"] = str(opencode_home)
        env["LAP_DISABLE_LIVE_CLI_PROBE"] = "1"
        env["LAP_AGY_BIN"] = "/nonexistent/agy-must-not-be-invoked"
        env.pop("LAP_MCP_ALL_TOOLS", None)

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

        # 9. mcp initialize + notifications/initialized + tools/list exact 7 core tools & --all-tools
        with MCPStdioClient(binary, ["mcp"], env) as client:
            tools_resp = client.request("tools/list", {})
            tool_names = {t["name"] for t in tools_resp["tools"]}
            assert tool_names == EXPECTED_CORE_MCP_TOOLS, (
                f"expected exact 7 core MCP tools {sorted(EXPECTED_CORE_MCP_TOOLS)}, got {sorted(tool_names)}"
            )

        with MCPStdioClient(binary, ["mcp", "--all-tools"], env) as all_client:
            all_tools_resp = all_client.request("tools/list", {})
            all_tool_names = {t["name"] for t in all_tools_resp["tools"]}
            assert len(all_tool_names) > len(EXPECTED_CORE_MCP_TOOLS), (
                f"expected --all-tools to expose >7 tools, got {len(all_tool_names)}: {sorted(all_tool_names)}"
            )
            assert EXPECTED_CORE_MCP_TOOLS.issubset(all_tool_names)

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

        # 19. Golden fixtures: Antigravity App (idle tail + PNG), Codex SQLite + malformed JSONL,
        #     Claude sidechain subagent, OpenCode SQLite
        ag_conv_id = "conv_ag_app_demo01"
        ag_uri = f"lap://antigravity/{ag_conv_id}"
        codex_sqlite_id = "thr_sqlite_codex_01"
        codex_sqlite_uri = f"lap://codex/{codex_sqlite_id}"
        claude_sub_id = "agent_sidechain_01"
        claude_sub_uri = f"lap://claude-code/{claude_sub_id}"
        opencode_id = "oc_demo_sess_01"
        opencode_uri = f"lap://opencode/{opencode_id}"

        create_antigravity_app_fixture(gemini_home, ag_conv_id)
        create_codex_sqlite_and_malformed_fixture(codex_home, codex_sqlite_id)
        create_claude_sidechain_fixture(claude_home, claude_sub_id)
        create_opencode_sqlite_fixture(opencode_home, opencode_id)

        p = run_cmd(binary, ["sync", "--full", "--json"], env)
        assert_ok(p, "check 19a: sync --full with golden fixtures")

        p = run_cmd(binary, ["ls", "--all", "--json"], env)
        assert_ok(p, "check 19b: ls --all without subagents")
        sess_by_uri = {s["sessionUri"]: s for s in json.loads(p.stdout)["sessions"]}
        assert ag_uri in sess_by_uri, f"missing Antigravity App session: {list(sess_by_uri)}"
        ag_sess = sess_by_uri[ag_uri]
        assert ag_sess.get("surface") == "app", f"expected surface=app: {ag_sess}"
        assert ag_sess.get("ownership") == "observed", f"expected ownership=observed: {ag_sess}"
        assert ag_sess.get("status") == "idle", f"expected status=idle: {ag_sess}"
        assert ag_sess.get("canSendTurn") is False, f"expected canSendTurn=false: {ag_sess}"

        assert codex_sqlite_uri in sess_by_uri, f"missing Codex SQLite session: {list(sess_by_uri)}"
        assert sess_by_uri[codex_sqlite_uri]["ownership"] == "attached"
        assert sess_by_uri[codex_sqlite_uri]["status"] == "idle"
        assert "lap://codex/thr_demo_codex" in sess_by_uri, "missing JSONL-only Codex session"
        assert opencode_uri in sess_by_uri, f"missing OpenCode session: {list(sess_by_uri)}"
        assert claude_sub_uri not in sess_by_uri, "sidechain subagent must be hidden by default"

        p = run_cmd(binary, ["ls", "--all", "--include-subagents", "--json"], env)
        assert_ok(p, "check 19c: ls --all --include-subagents")
        sub_uris = {s["sessionUri"]: s for s in json.loads(p.stdout)["sessions"]}
        assert claude_sub_uri in sub_uris, f"expected sidechain subagent when --include-subagents set: {list(sub_uris)}"
        assert sub_uris[claude_sub_uri].get("isSubagent") is True

        # 20. Real-subprocess MCP stdio E2E: cold agents_list on fresh LAP_HOME (< 32 KB)
        cold_env = env.copy()
        cold_env["LAP_HOME"] = str(tmp_path / "lap-mcp-cold")
        with MCPStdioClient(binary, ["mcp"], cold_env) as cold_mcp:
            cold_list_res = cold_mcp.call_tool("agents_list", {})
            assert not cold_list_res.get("isError"), f"cold agents_list error: {cold_list_res}"
            cold_md = tool_text(cold_list_res)
            assert len(cold_md.encode("utf-8")) < 32 * 1024, f"cold agents_list exceeded 32 KB: {len(cold_md)}"
            assert "## Local Agent Sessions" in cold_md

        # 21-25. Full MCP stdio E2E on warm synced LAP_HOME
        with MCPStdioClient(binary, ["mcp"], env) as mcp:
            # 21. agents_list (warm, Markdown default, < 32 KB, shows all 4 harnesses) + sessions_search
            list_res = mcp.call_tool("agents_list", {"limit": 50})
            assert not list_res.get("isError"), f"warm agents_list error: {list_res}"
            list_md = tool_text(list_res)
            assert len(list_md.encode("utf-8")) < 32 * 1024
            assert ag_uri in list_md and "antigravity/app | idle" in list_md, f"missing AG app idle in:\n{list_md}"
            assert codex_sqlite_uri in list_md, f"missing Codex SQLite in:\n{list_md}"
            assert "lap://claude-code/ses_demo_claude" in list_md, f"missing Claude in:\n{list_md}"
            assert opencode_uri in list_md, f"missing OpenCode in:\n{list_md}"

            search_codex = mcp.call_tool("sessions_search", {"query": "kestrel_sqlite_codex_token"})
            assert not search_codex.get("isError")
            assert codex_sqlite_uri in tool_text(search_codex), f"search missed Codex SQLite: {tool_text(search_codex)}"

            search_claude = mcp.call_tool("sessions_search", {"query": "JWT refresh"})
            assert not search_claude.get("isError")
            assert "lap://claude-code/ses_demo_claude" in tool_text(search_claude), (
                f"search missed Claude: {tool_text(search_claude)}"
            )

            # 22. session_read: selector forms (full URI, bare ID, >=4 suffix, >=4 prefix, too-short error)
            #     and all 7 views (summary, outline, slice, files, media with ImageContent, handoff, inbox)
            for label, selector in [
                ("full URI", ag_uri),
                ("bare ID", ag_conv_id),
                (">=4-char suffix", "demo01"),
                (">=4-char prefix", "conv_ag_app"),
            ]:
                r = mcp.call_tool("session_read", {"sessionUri": selector, "view": "summary"})
                assert not r.get("isError"), f"session_read ({label}={selector}) failed: {r}"
                assert ag_uri in tool_text(r), f"session_read ({label}) unexpected body: {tool_text(r)}"

            short_err = mcp.call_tool("session_read", {"sessionUri": "ab", "view": "summary"})
            assert short_err.get("isError") is True, f"expected isError for too-short selector: {short_err}"

            for view_name, extra in [
                ("summary", {}),
                ("outline", {}),
                ("slice", {"turns": "1:4"}),
                ("files", {}),
                ("handoff", {"targetDriver": "codex"}),
                ("inbox", {}),
            ]:
                vr = mcp.call_tool("session_read", {"sessionUri": ag_uri, "view": view_name, **extra})
                assert not vr.get("isError"), f"session_read view={view_name} failed: {vr}"
                assert len(tool_text(vr).strip()) > 0, f"session_read view={view_name} returned empty text"

            media_res = mcp.call_tool("session_read", {"sessionUri": ag_uri, "view": "media", "includeImages": True})
            assert not media_res.get("isError"), f"session_read view=media failed: {media_res}"
            image_blocks = [c for c in media_res.get("content", []) if c.get("type") == "image"]
            assert len(image_blocks) >= 1, f"expected inline MCP image block for Antigravity PNG: {media_res}"
            assert image_blocks[0].get("mimeType") == "image/png"
            assert base64.b64decode(image_blocks[0]["data"]) == PNG_1X1_BYTES

            # 23. agent_send: mode="turn" upfront refusal on Antigravity App (no `agy` invocation),
            #     mode="message" -> queued_unread -> session_read(view="inbox") -> mode="ack" -> read_acked
            refused_turn = mcp.call_tool(
                "agent_send",
                {"sessionUri": ag_uri, "mode": "turn", "message": "Should refuse upfront"},
            )
            assert refused_turn.get("isError") is True, f"expected upfront refusal on Antigravity App turn: {refused_turn}"
            refusal_text = tool_text(refused_turn).lower()
            assert "cansendturn=false" in refusal_text or "observed" in refusal_text or "unsupported" in refusal_text, (
                f"unexpected refusal text: {refusal_text}"
            )
            assert "agy -p failed" not in refusal_text, f"must refuse upfront without shelling out to agy: {refusal_text}"

            msg_res = mcp.call_tool(
                "agent_send",
                {"sessionUri": ag_uri, "mode": "message", "message": "MCP mailbox roundtrip ping", "format": "json"},
            )
            assert not msg_res.get("isError"), f"agent_send(mode=message) failed: {msg_res}"
            msg_payload = json.loads(tool_text(msg_res))
            msg_id = msg_payload["messageId"]
            assert msg_payload["deliveryActual"] == "queued_mailbox"

            inbox_unread = mcp.call_tool(
                "session_read",
                {"sessionUri": ag_uri, "view": "inbox", "format": "json"},
            )
            assert not inbox_unread.get("isError")
            inbox_data = json.loads(tool_text(inbox_unread))
            matched = [m for m in inbox_data["messages"] if m["id"] == msg_id]
            assert len(matched) == 1 and matched[0]["state"] == "queued_unread", f"expected queued_unread: {inbox_data}"

            ack_res = mcp.call_tool(
                "agent_send",
                {"sessionUri": ag_uri, "mode": "ack", "format": "json"},
            )
            assert not ack_res.get("isError")
            assert json.loads(tool_text(ack_res))["acked"] >= 1

            inbox_acked = mcp.call_tool(
                "session_read",
                {"sessionUri": ag_uri, "view": "inbox", "includeAcked": True, "messageId": msg_id, "format": "json"},
            )
            assert not inbox_acked.get("isError")
            acked_msgs = json.loads(tool_text(inbox_acked))["messages"]
            assert len(acked_msgs) == 1 and acked_msgs[0]["state"] == "read_acked", f"expected read_acked: {acked_msgs}"

            # 24. agent_spawn (driver=mock, background=true) -> agent_send(mode=steer) -> agent_wait -> agent_stop
            spawn_res = mcp.call_tool(
                "agent_spawn",
                {
                    "driver": "mock",
                    "background": True,
                    "cwd": str(git_repo),
                    "prompt": "[sleep:700ms] mcp lifecycle task",
                    "format": "json",
                },
            )
            assert not spawn_res.get("isError"), f"agent_spawn failed: {spawn_res}"
            spawn_data = json.loads(tool_text(spawn_res))
            spawn_uri = spawn_data["sessionUri"]
            spawn_turn = spawn_data["turnId"]
            assert spawn_uri.startswith("lap://mock/") and spawn_turn, f"unexpected spawn payload: {spawn_data}"

            steer_res = mcp.call_tool(
                "agent_send",
                {
                    "sessionUri": spawn_uri,
                    "mode": "steer",
                    "expectedTurnId": spawn_turn,
                    "message": "focus on conformance",
                    "strategy": "inject",
                    "format": "json",
                },
            )
            assert not steer_res.get("isError"), f"agent_send(mode=steer) failed: {steer_res}"
            steer_data = json.loads(tool_text(steer_res))
            assert steer_data["deliveryStatus"] == "accepted_in_turn", f"unexpected steer result: {steer_data}"

            wait_res = mcp.call_tool(
                "agent_wait",
                {"sessionUri": spawn_uri, "timeoutMs": 5000, "format": "json"},
            )
            assert not wait_res.get("isError"), f"agent_wait failed: {wait_res}"
            wait_data = json.loads(tool_text(wait_res))
            assert wait_data["timedOut"] is False, f"agent_wait timed out: {wait_data}"
            assert "focus on conformance" in wait_data.get("latestOutput", ""), (
                f"expected steered output in agent_wait: {wait_data}"
            )

            stop_res = mcp.call_tool(
                "agent_stop",
                {"sessionUri": spawn_uri, "format": "json"},
            )
            assert not stop_res.get("isError"), f"agent_stop failed: {stop_res}"
            assert json.loads(tool_text(stop_res))["stopped"] is True

            # 25. resources/list + resources/templates/list + resources/read + prompts/list + prompts/get
            res_list = mcp.request("resources/list", {})
            static_uris = [r["uri"] for r in res_list.get("resources", [])]
            assert "lap://inbox/unread" in static_uris, f"missing lap://inbox/unread in resources/list: {static_uris}"
            for r_uri in static_uris:
                rr = mcp.request("resources/read", {"uri": r_uri})
                assert len(rr.get("contents", [])) >= 1, f"empty resources/read for {r_uri}"

            tpl_list = mcp.request("resources/templates/list", {})
            tpl_uris = {t["uriTemplate"] for t in tpl_list.get("resourceTemplates", [])}
            for expected_tpl in ("lap://{driver}/{id}", "lap://{driver}/{id}/files", "lap://{driver}/{id}/media/{name}"):
                assert expected_tpl in tpl_uris, f"missing resource template {expected_tpl}: {tpl_uris}"

            for concrete_uri in (ag_uri, f"{ag_uri}/files", f"{ag_uri}/media/screenshot.png"):
                rr = mcp.request("resources/read", {"uri": concrete_uri})
                contents = rr.get("contents", [])
                assert len(contents) == 1, f"unexpected resources/read for {concrete_uri}: {rr}"
                if concrete_uri.endswith(".png"):
                    assert base64.b64decode(contents[0]["blob"]) == PNG_1X1_BYTES
                else:
                    assert len(contents[0].get("text", "").strip()) > 0

            prompts_list = mcp.request("prompts/list", {})
            prompt_items = prompts_list.get("prompts", [])
            assert len(prompt_items) >= 3, f"expected >= 3 MCP prompts, got {prompt_items}"
            for p_item in prompt_items:
                p_name = p_item["name"]
                p_args: dict[str, str] = {}
                for arg in p_item.get("arguments", []):
                    if arg.get("required"):
                        if arg["name"] == "sessionUri":
                            p_args["sessionUri"] = ag_uri
                        else:
                            p_args[arg["name"]] = "conformance-sample"
                pr = mcp.request("prompts/get", {"name": p_name, "arguments": p_args})
                assert len(pr.get("messages", [])) >= 1, f"empty messages for prompt {p_name}: {pr}"

    print("LAP v0.1 conformance: ALL 25 CHECKS PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
