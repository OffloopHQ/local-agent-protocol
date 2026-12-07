"""Unit & integration tests for the LAP Python workflow SDK (`lap_workflow.py`).

Uses only Python stdlib (`unittest.IsolatedAsyncioTestCase`), `LAP_AGENTS_BIN`,
an isolated temporary `LAP_HOME`, and `driver="mock"`.
"""

from __future__ import annotations

import asyncio
import contextlib
import io
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

SDK_DIR = Path(__file__).resolve().parent
if str(SDK_DIR) not in sys.path:
    sys.path.insert(0, str(SDK_DIR))

import lap_workflow  # noqa: E402
from lap_workflow import (  # noqa: E402
    LAPCommandError,
    agent,
    fanout,
    handoff,
    parallel,
    phase,
    pipeline,
    search_transcripts,
    workflow_args,
)


def _resolve_agents_bin() -> str:
    env_bin = os.environ.get("LAP_AGENTS_BIN", "").strip()
    if env_bin:
        return env_bin
    found = shutil.which("agents")
    return found or "agents"


class TestLAPWorkflowSDK(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self._orig_env = os.environ.copy()
        self._tmp = tempfile.TemporaryDirectory(prefix="lap-py-sdk-test-")
        self.tmp_path = Path(self._tmp.name)

        self.lap_home = self.tmp_path / "lap"
        self.codex_home = self.tmp_path / "codex_home"
        self.claude_home = self.tmp_path / "claude_home"
        self.claude_appsupport = self.tmp_path / "claude_appsupport"
        self.gemini_home = self.tmp_path / "gemini_home"
        self.opencode_home = self.tmp_path / "opencode_home"
        for d in (
            self.codex_home,
            self.claude_home,
            self.claude_appsupport,
            self.gemini_home,
            self.opencode_home,
        ):
            d.mkdir(parents=True, exist_ok=True)

        os.environ["LAP_AGENTS_BIN"] = _resolve_agents_bin()
        os.environ["LAP_HOME"] = str(self.lap_home)
        os.environ["CODEX_HOME"] = str(self.codex_home)
        os.environ["LAP_CLAUDE_HOME"] = str(self.claude_home)
        os.environ["LAP_CLAUDE_APPSUPPORT"] = str(self.claude_appsupport)
        os.environ["LAP_GEMINI_HOME"] = str(self.gemini_home)
        os.environ["LAP_ANTIGRAVITY_HOME"] = str(self.gemini_home)
        os.environ["LAP_OPENCODE_DATA_DIR"] = str(self.opencode_home)
        os.environ["LAP_DISABLE_LIVE_CLI_PROBE"] = "1"
        os.environ.pop("LAP_WORKFLOW_ARGS", None)

    def tearDown(self) -> None:
        os.environ.clear()
        os.environ.update(self._orig_env)
        self._tmp.cleanup()

    def _seed_codex_fixture(self, thread_id: str, keyword: str) -> str:
        sess_dir = self.codex_home / "sessions" / "2026" / "12" / "05"
        sess_dir.mkdir(parents=True, exist_ok=True)
        lines = [
            json.dumps({
                "type": "session_meta",
                "timestamp": "2026-12-05T12:00:00Z",
                "payload": {"id": thread_id, "cwd": str(self.tmp_path)},
            }),
            json.dumps({
                "type": "response_item",
                "timestamp": "2026-12-05T12:00:05Z",
                "payload": {
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": f"Investigated {keyword} in sdk/python."}],
                },
            }),
        ]
        (sess_dir / f"rollout-{thread_id}.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
        return f"lap://codex/{thread_id}"

    def test_phase_emits_structured_markers(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stderr(buf):
            with phase("Build & Verify"):
                pass
        records = [json.loads(line) for line in buf.getvalue().strip().splitlines()]
        self.assertEqual(records[0], {"type": "phase.start", "name": "Build & Verify"})
        self.assertEqual(records[1], {"type": "phase.end", "name": "Build & Verify", "ok": True})

        buf_err = io.StringIO()
        with contextlib.redirect_stderr(buf_err):
            with self.assertRaises(RuntimeError):
                with phase("Failing Phase"):
                    raise RuntimeError("boom")
        err_records = [json.loads(line) for line in buf_err.getvalue().strip().splitlines()]
        self.assertEqual(err_records[1], {"type": "phase.end", "name": "Failing Phase", "ok": False})

    def test_workflow_args_parsing(self) -> None:
        self.assertEqual(workflow_args(), {})
        os.environ["LAP_WORKFLOW_ARGS"] = json.dumps({"repo": "lap", "limit": 5})
        self.assertEqual(workflow_args(), {"repo": "lap", "limit": 5})
        os.environ["LAP_WORKFLOW_ARGS"] = json.dumps(["a", "b"])
        self.assertEqual(workflow_args(), {"value": ["a", "b"]})

    async def test_agent_single_turn_and_schema(self) -> None:
        out = await agent("Hello single turn", driver="mock", cwd=str(self.tmp_path))
        self.assertIsInstance(out, str)
        self.assertIn("Hello single turn", out)

        structured = await agent(
            'Return summary [json:{"ok":true,"count":3}]',
            driver="mock",
            schema={
                "type": "object",
                "required": ["ok", "count"],
                "properties": {"ok": {"type": "boolean"}, "count": {"type": "integer"}},
            },
            cwd=str(self.tmp_path),
        )
        self.assertEqual(structured, {"ok": True, "count": 3})

    async def test_agent_multi_turn_preserves_session_uri(self) -> None:
        reviewer = agent("You are a reviewer.", driver="mock", cwd=str(self.tmp_path))
        first = await reviewer("Inspect auth.go")
        self.assertIn("You are a reviewer.", first)
        self.assertIn("Inspect auth.go", first)
        first_uri = reviewer.session_uri
        self.assertIsNotNone(first_uri)
        assert first_uri is not None
        self.assertTrue(first_uri.startswith("lap://mock/"))
        self.assertIsInstance(reviewer.last_receipt, dict)
        self.assertIn("autoSubscribed", reviewer.last_receipt or {})

        second = await reviewer("Propose minimal fix")
        self.assertIn("Propose minimal fix", second)
        self.assertEqual(reviewer.session_uri, first_uri)

    async def test_agent_auto_subscribe_receipt_and_opt_out(self) -> None:
        coord_uri = "lap://antigravity/py-sdk-coord-1"
        opt_out_handle = agent(
            "Opt out task",
            driver="mock",
            cwd=str(self.tmp_path),
            auto_subscribe=False,
            notify_session_uri=coord_uri,
        )
        out = await opt_out_handle
        self.assertIn("Opt out task", out)
        self.assertIsNotNone(opt_out_handle.last_receipt)
        assert opt_out_handle.last_receipt is not None
        self.assertFalse(opt_out_handle.auto_subscribed)
        self.assertTrue(opt_out_handle.last_receipt.get("autoSubscribeOptedOut"))
        self.assertEqual(opt_out_handle.last_receipt.get("subscriptionStatus"), "opted_out")

        # Continuing a background-hosted session via SDK auto-subscribes and exposes subscription_id!
        spawned = await lap_workflow._run_cli(
            ["spawn", "--driver", "mock", "--bg", "--cwd", str(self.tmp_path), "--auto-subscribe=false", "--json"],
            cwd=str(self.tmp_path),
        )
        bg_uri = spawned["sessionUri"]
        try:
            handle = agent(driver="mock", cwd=str(self.tmp_path), notify_session_uri=coord_uri)
            handle.session_uri = bg_uri
            res = await handle("Continue hosted session via Python SDK")
            self.assertIn("Continue hosted session via Python SDK", res)
            self.assertTrue(handle.auto_subscribed)
            self.assertIsNotNone(handle.subscription_id)
            assert handle.subscription_id is not None
            self.assertTrue(handle.subscription_id.startswith("sub-"))
            assert handle.last_receipt is not None
            self.assertEqual(handle.last_receipt.get("eventFilter"), "final,blocker")
            self.assertTrue(handle.last_receipt.get("taskBound"))
            self.assertFalse(handle.last_receipt.get("continuous"))

            # Explicit opt-in events & continuous forwarding
            opt_in_handle = agent(
                driver="mock",
                cwd=str(self.tmp_path),
                notify_session_uri=coord_uri,
                events=["final", "blocker", "milestone"],
                continuous=True,
            )
            opt_in_handle.session_uri = bg_uri
            res2 = await opt_in_handle("Continue hosted session with opt-in milestone")
            self.assertIn("Continue hosted session with opt-in milestone", res2)
            assert opt_in_handle.last_receipt is not None
            self.assertEqual(opt_in_handle.last_receipt.get("eventFilter"), "final,blocker,milestone")
            self.assertTrue(opt_in_handle.last_receipt.get("continuous"))
        finally:
            await lap_workflow._run_cli(["stop", bg_uri, "--json"], cwd=str(self.tmp_path))

    async def test_parallel_order_concurrency_and_fail_fast(self) -> None:
        active = 0
        peak = 0

        async def work(item: int) -> int:
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            # Invert sleep duration so order preservation is genuinely exercised.
            await asyncio.sleep(0.03 * (5 - item))
            active -= 1
            return item * 10

        res = await parallel([1, 2, 3, 4], work, max_concurrency=2, fail_fast=True)
        self.assertEqual(res, [10, 20, 30, 40])
        self.assertLessEqual(peak, 2)

        async def flaky(item: int) -> int:
            if item == 2:
                raise ValueError("bad item 2")
            await asyncio.sleep(0.02)
            return item

        with self.assertRaises(ValueError):
            await parallel([1, 2, 3], flaky, max_concurrency=3, fail_fast=True)

        partial = await parallel([1, 2, 3], flaky, max_concurrency=3, fail_fast=False)
        self.assertEqual(partial[0], 1)
        self.assertIsInstance(partial[1], dict)
        self.assertIn("bad item 2", partial[1]["error"])
        self.assertEqual(partial[1]["index"], 1)
        self.assertEqual(partial[2], 3)

    async def test_pipeline_runs_sequentially(self) -> None:
        order: list[str] = []

        async def step(name: str) -> str:
            order.append(f"start:{name}")
            await asyncio.sleep(0.01)
            order.append(f"end:{name}")
            return name.upper()

        res = await pipeline(["a", "b", "c"], step)
        self.assertEqual(res, ["A", "B", "C"])
        self.assertEqual(order, ["start:a", "end:a", "start:b", "end:b", "start:c", "end:c"])

    async def test_fanout_inline_and_csv(self) -> None:
        inline_res = await fanout(
            [{"file": "auth.go"}, {"file": "billing.go"}],
            "Audit {file}",
            driver="mock",
            max_concurrency=2,
        )
        self.assertEqual(len(inline_res), 2)
        self.assertIn("Audit auth.go", inline_res[0])
        self.assertIn("Audit billing.go", inline_res[1])

        csv_path = self.tmp_path / "items.csv"
        csv_path.write_text("id,target\n1,pkg/a.go\n2,pkg/b.go\n", encoding="utf-8")
        csv_res = await fanout(
            csv_path,
            "Check #{id}: {target}",
            driver="mock",
            max_concurrency=2,
        )
        self.assertEqual(len(csv_res), 2)
        self.assertIn("Check #1: pkg/a.go", csv_res[0])
        self.assertIn("Check #2: pkg/b.go", csv_res[1])

    async def test_search_transcripts_and_handoff(self) -> None:
        uri = self._seed_codex_fixture("thr_py_sdk_01", "py_sdk_canary_token")
        # Sync once via CLI so FTS5 has the seeded fixture indexed.
        await lap_workflow._run_cli(["sync", "--full", "--json"])

        hits = await search_transcripts("py_sdk_canary_token", limit=10)
        self.assertGreaterEqual(len(hits), 1)
        self.assertTrue(any(h.get("sessionUri") == uri for h in hits), f"unexpected hits: {hits}")

        pkt = await handoff(uri, target_driver="claude-code", budget=1500)
        self.assertEqual(pkt.get("sourceUri"), uri)
        self.assertEqual(pkt.get("targetDriver"), "claude-code")

    async def test_lap_command_error_on_failure(self) -> None:
        with self.assertRaises(LAPCommandError) as ctx:
            await handoff("lap://codex/does_not_exist_9999", target_driver="codex")
        self.assertNotEqual(ctx.exception.returncode, 0)
        self.assertTrue(len(ctx.exception.args_cmd) >= 2)


if __name__ == "__main__":
    unittest.main()
