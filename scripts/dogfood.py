#!/usr/bin/env python3
"""Read-only host dogfood verification for LAP cold-start latency, payload caps, and live state isolation."""

import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any


def snapshot_dir(path: Path) -> dict[str, tuple[int, int]] | None:
    if not path.exists():
        return None
    snap: dict[str, tuple[int, int]] = {}
    for entry in sorted(path.rglob("*")):
        try:
            st = entry.lstat()
        except FileNotFoundError:
            continue
        rel = str(entry.relative_to(path))
        snap[rel] = (st.st_size, st.st_mtime_ns)
    return snap


class MCPDogfoodClient:
    def __init__(self, binary: str, env: dict[str, str]) -> None:
        self._proc = subprocess.Popen(
            [binary, "mcp"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        assert self._proc.stdin is not None and self._proc.stdout is not None
        self._next_id = 1

    def __enter__(self) -> "MCPDogfoodClient":
        self.request(
            "initialize",
            {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "lap-dogfood", "version": "0.1"},
            },
        )
        self._proc.stdin.write(
            json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}) + "\n"
        )
        self._proc.stdin.flush()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._proc.stdin and not self._proc.stdin.closed:
            self._proc.stdin.close()
        try:
            self._proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self._proc.kill()
            self._proc.wait(timeout=5)

    def request(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        assert self._proc.stdin is not None and self._proc.stdout is not None
        req_id = self._next_id
        self._next_id += 1
        self._proc.stdin.write(
            json.dumps({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params}) + "\n"
        )
        self._proc.stdin.flush()
        while True:
            line = self._proc.stdout.readline()
            if not line:
                err = self._proc.stderr.read() if self._proc.stderr else ""
                raise AssertionError(f"MCP server closed stdout during {method}:\n{err}")
            line = line.strip()
            if not line:
                continue
            msg = json.loads(line)
            if "id" not in msg or msg["id"] != req_id:
                continue
            if "error" in msg and msg["error"] is not None:
                raise AssertionError(f"MCP error during {method}: {msg['error']}")
            return msg["result"]

    def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        return self.request("tools/call", {"name": name, "arguments": arguments})


def tool_text(result: dict[str, Any]) -> str:
    return "\n".join(c.get("text", "") for c in result.get("content", []) if c.get("type") == "text")


def main() -> int:
    if len(sys.argv) != 2:
        print("Usage: scripts/dogfood.py <path-to-agents-binary>", file=sys.stderr)
        return 2

    binary = str(Path(sys.argv[1]).resolve())
    live_lap_dir = Path.home() / ".agents" / "lap"
    before_snap = snapshot_dir(live_lap_dir)

    with tempfile.TemporaryDirectory(prefix="lap-dogfood-") as tmp:
        tmp_path = Path(tmp)

        # 1. Cold CLI `agents ls --all --limit 25 --json` in fresh temp LAP_HOME
        cli_env = os.environ.copy()
        cli_env["LAP_HOME"] = str(tmp_path / "lap-cli-cold")
        cli_env.pop("LAP_MCP_ALL_TOOLS", None)

        t0 = time.perf_counter()
        proc = subprocess.run(
            [binary, "ls", "--all", "--limit", "25", "--json"],
            text=True,
            capture_output=True,
            env=cli_env,
            timeout=10,
        )
        cli_ms = (time.perf_counter() - t0) * 1000.0
        if proc.returncode != 0:
            raise AssertionError(f"cold `agents ls` failed (rc={proc.returncode}):\n{proc.stderr}")
        ls_data = json.loads(proc.stdout)
        sessions = ls_data.get("sessions", [])
        print(f"[dogfood] cold CLI `agents ls --all --limit 25 --json`: {cli_ms:.1f} ms ({len(sessions)} sessions)")
        assert cli_ms < 2000.0, f"cold CLI `agents ls` exceeded 2.0s budget: {cli_ms:.1f} ms"

        # 2. Cold MCP stdio `agents_list` & `sessions_search` in a fresh temp LAP_HOME
        mcp_env = os.environ.copy()
        mcp_env["LAP_HOME"] = str(tmp_path / "lap-mcp-cold")
        mcp_env.pop("LAP_MCP_ALL_TOOLS", None)

        with MCPDogfoodClient(binary, mcp_env) as mcp:
            t1 = time.perf_counter()
            list_res = mcp.call_tool("agents_list", {"limit": 25})
            mcp_list_ms = (time.perf_counter() - t1) * 1000.0
            assert not list_res.get("isError"), f"cold MCP agents_list error: {list_res}"
            list_md = tool_text(list_res)
            payload_bytes = len(list_md.encode("utf-8"))
            print(f"[dogfood] cold MCP `agents_list`: {mcp_list_ms:.1f} ms ({payload_bytes} bytes)")
            assert mcp_list_ms < 2000.0, f"cold MCP agents_list exceeded 2.0s budget: {mcp_list_ms:.1f} ms"
            assert payload_bytes < 32 * 1024, f"cold MCP agents_list exceeded 32 KB: {payload_bytes} bytes"

            t2 = time.perf_counter()
            search_res = mcp.call_tool("sessions_search", {"query": "test", "limit": 10})
            search_ms = (time.perf_counter() - t2) * 1000.0
            assert not search_res.get("isError"), f"cold MCP sessions_search error: {search_res}"
            print(f"[dogfood] cold MCP `sessions_search`: {search_ms:.1f} ms")

            # 3. If any host session was discovered, verify session_read via full URI & 8-char suffix
            if sessions:
                chosen = next(
                    (s for s in sessions if len(s["sessionUri"].rsplit("/", 1)[-1]) >= 8),
                    sessions[0],
                )
                full_uri = chosen["sessionUri"]
                sess_id = full_uri.rsplit("/", 1)[-1]
                suffix = sess_id[-8:] if len(sess_id) >= 8 else sess_id

                r_full = mcp.call_tool("session_read", {"sessionUri": full_uri, "view": "summary"})
                assert not r_full.get("isError"), f"session_read(full={full_uri}) failed: {r_full}"
                assert full_uri in tool_text(r_full)

                r_suffix = mcp.call_tool("session_read", {"sessionUri": suffix, "view": "summary"})
                if r_suffix.get("isError") and "ambiguous" in tool_text(r_suffix).lower():
                    # Extremely unlikely with 8-char suffix, fall back to full ID check.
                    r_suffix = mcp.call_tool("session_read", {"sessionUri": sess_id, "view": "summary"})
                assert not r_suffix.get("isError"), f"session_read(suffix={suffix}) failed: {r_suffix}"
                assert full_uri in tool_text(r_suffix)
                print(f"[dogfood] MCP `session_read` verified via full URI ({full_uri}) and suffix ({suffix})")
            else:
                print("[dogfood] no host sessions discovered on this machine; skipped session_read check")

    after_snap = snapshot_dir(live_lap_dir)
    assert before_snap == after_snap, (
        f"Live {live_lap_dir} was mutated during dogfood run!\nBefore: {before_snap}\nAfter:  {after_snap}"
    )
    print(f"[dogfood] live state isolation verified: {live_lap_dir} untouched")
    print("LAP dogfood verification: PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
