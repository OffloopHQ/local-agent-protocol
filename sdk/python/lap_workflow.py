"""Code-driven workflow SDK for Local Agent Protocol (LAP).

Pure Python 3.10+ asyncio SDK with zero third-party dependencies.
Invokes the LAP CLI binary configured via ``LAP_AGENTS_BIN`` (default: ``agents``).
"""

from __future__ import annotations

import asyncio
import csv
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, Iterable, Sequence, TypeVar

T = TypeVar("T")
R = TypeVar("R")


class LAPCommandError(RuntimeError):
    """Raised when an underlying ``agents`` CLI invocation exits non-zero."""

    def __init__(self, args: Sequence[str], returncode: int, stderr: str, stdout: str = "") -> None:
        self.args_cmd = list(args)
        self.returncode = returncode
        self.stderr = stderr
        self.stdout = stdout
        detail = stderr.strip() or stdout.strip() or f"exit code {returncode}"
        super().__init__(f"LAP CLI failed ({' '.join(args)}): {detail}")


def agents_bin() -> str:
    """Return the configured LAP CLI binary path."""
    return os.environ.get("LAP_AGENTS_BIN", "agents")


def workflow_args() -> dict[str, Any]:
    """Return JSON arguments passed via ``LAP_WORKFLOW_ARGS``."""
    raw = os.environ.get("LAP_WORKFLOW_ARGS", "").strip()
    if not raw:
        return {}
    parsed = json.loads(raw)
    return parsed if isinstance(parsed, dict) else {"value": parsed}


async def _run_cli(args: Sequence[str], *, cwd: str | None = None) -> Any:
    cmd = [agents_bin(), *args]
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        cwd=cwd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout_bytes, stderr_bytes = await proc.communicate()
    stdout = stdout_bytes.decode("utf-8", errors="replace").strip()
    stderr = stderr_bytes.decode("utf-8", errors="replace").strip()
    if proc.returncode != 0:
        raise LAPCommandError(cmd, proc.returncode or 1, stderr, stdout)
    if not stdout:
        return {}
    try:
        return json.loads(stdout)
    except json.JSONDecodeError:
        return {"output": stdout}


@dataclass
class PhaseContext:
    """Marks a named workflow phase; works standalone or as a context manager."""

    name: str

    def __enter__(self) -> PhaseContext:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        _emit_event("phase.end", {"name": self.name, "ok": exc is None})


def _emit_event(event_type: str, payload: dict[str, Any]) -> None:
    record = {"type": event_type, **payload}
    print(json.dumps(record), file=sys.stderr, flush=True)


def phase(name: str) -> PhaseContext:
    """Emit a structured phase marker and return a context manager."""
    _emit_event("phase.start", {"name": name})
    return PhaseContext(name=name)


class AgentHandle:
    """Lazy agent handle supporting both single-turn ``await`` and multi-turn calls.

    Single-turn::

        result = await agent("Summarize README.md", schema={"type": "object"})

    Multi-turn stateful session::

        reviewer = agent("You are a security reviewer.", driver="claude-code")
        first = await reviewer("Audit auth.go")
        second = await reviewer("Suggest minimal patches for those findings")
    """

    def __init__(
        self,
        prompt: str | None = None,
        *,
        schema: dict[str, Any] | None = None,
        driver: str = "codex",
        role: str | None = None,
        workspace: str = "shared",
        model: str | None = None,
        gate: dict[str, Any] | str | None = None,
        cwd: str | None = None,
        auto_subscribe: bool = True,
        notify_session_uri: str | None = None,
        events: list[str] | None = None,
        continuous: bool | None = None,
    ) -> None:
        self.initial_prompt = prompt
        self.schema = schema
        self.driver = driver
        self.role = role
        self.workspace = workspace
        self.model = model
        self.gate = gate
        self.cwd = cwd
        self.auto_subscribe = auto_subscribe
        self.notify_session_uri = notify_session_uri
        self.events = list(events) if events is not None else None
        self.continuous = continuous
        self.session_uri: str | None = None
        self.subscription_id: str | None = None
        self.auto_subscribed: bool = False
        self.last_receipt: dict[str, Any] | None = None
        self._turns: int = 0

    def _build_args(
        self,
        prompt: str,
        *,
        schema: dict[str, Any] | None = None,
        gate: dict[str, Any] | str | None = None,
        auto_subscribe: bool | None = None,
        notify_session_uri: str | None = None,
        events: list[str] | None = None,
        continuous: bool | None = None,
    ) -> list[str]:
        effective_schema = schema if schema is not None else self.schema
        effective_gate = gate if gate is not None else self.gate
        effective_auto_sub = self.auto_subscribe if auto_subscribe is None else auto_subscribe
        effective_notify = notify_session_uri if notify_session_uri is not None else self.notify_session_uri
        effective_events = events if events is not None else self.events
        effective_continuous = self.continuous if continuous is None else continuous

        cli_args: list[str] = ["run", "--json", "--driver", self.driver]
        if self.session_uri:
            cli_args.extend(["--session", self.session_uri])
        else:
            if self.workspace:
                cli_args.extend(["--workspace", self.workspace])
            if self.role:
                cli_args.extend(["--role", self.role])
            if self.model:
                cli_args.extend(["--model", self.model])
        if not effective_auto_sub:
            cli_args.append("--auto-subscribe=false")
        if effective_continuous:
            cli_args.append("--continuous")
        if effective_events:
            cli_args.extend(["--events", ",".join(effective_events)])
        if effective_notify:
            cli_args.extend(["--notify", effective_notify])
        if effective_schema is not None:
            cli_args.extend(["--output-schema", json.dumps(effective_schema)])
        if effective_gate is not None:
            gate_payload = (
                json.dumps({"command": effective_gate})
                if isinstance(effective_gate, str)
                else json.dumps(effective_gate)
            )
            cli_args.extend(["--gate", gate_payload])
        cli_args.append(prompt)
        return cli_args

    async def _execute_turn(
        self,
        prompt: str,
        *,
        schema: dict[str, Any] | None = None,
        gate: dict[str, Any] | str | None = None,
        auto_subscribe: bool | None = None,
        notify_session_uri: str | None = None,
        events: list[str] | None = None,
        continuous: bool | None = None,
    ) -> Any:
        if self._turns == 0 and self.initial_prompt and prompt != self.initial_prompt:
            combined_prompt = f"{self.initial_prompt}\n\n{prompt}"
        else:
            combined_prompt = prompt

        cli_args = self._build_args(
            combined_prompt,
            schema=schema,
            gate=gate,
            auto_subscribe=auto_subscribe,
            notify_session_uri=notify_session_uri,
            events=events,
            continuous=continuous,
        )
        resp = await _run_cli(cli_args, cwd=self.cwd)
        self._turns += 1

        if isinstance(resp, dict):
            self.last_receipt = resp
            uri = resp.get("sessionUri") or resp.get("session_uri")
            if isinstance(uri, str) and uri:
                self.session_uri = uri
            sub_id = resp.get("subscriptionId") or resp.get("activeSubscriptionId")
            if isinstance(sub_id, str) and sub_id:
                self.subscription_id = sub_id
            if "autoSubscribed" in resp:
                self.auto_subscribed = bool(resp.get("autoSubscribed"))
            if "structuredOutput" in resp and resp["structuredOutput"] is not None:
                return resp["structuredOutput"]
            if "output" in resp:
                return resp["output"]
        return resp

    def __await__(self):
        if self.initial_prompt is None:
            raise ValueError("Cannot await an agent without an initial prompt; call it with a prompt instead.")
        return self._execute_turn(self.initial_prompt).__await__()

    async def __call__(
        self,
        prompt: str,
        *,
        schema: dict[str, Any] | None = None,
        gate: dict[str, Any] | str | None = None,
        auto_subscribe: bool | None = None,
        notify_session_uri: str | None = None,
        events: list[str] | None = None,
        continuous: bool | None = None,
    ) -> Any:
        return await self._execute_turn(
            prompt,
            schema=schema,
            gate=gate,
            auto_subscribe=auto_subscribe,
            notify_session_uri=notify_session_uri,
            events=events,
            continuous=continuous,
        )


def agent(
    prompt: str | None = None,
    *,
    schema: dict[str, Any] | None = None,
    driver: str = "codex",
    role: str | None = None,
    workspace: str = "shared",
    model: str | None = None,
    gate: dict[str, Any] | str | None = None,
    cwd: str | None = None,
    auto_subscribe: bool = True,
    notify_session_uri: str | None = None,
    events: list[str] | None = None,
    continuous: bool | None = None,
) -> AgentHandle:
    """Create a lazy agent handle for single-turn ``await`` or stateful multi-turn calls."""
    return AgentHandle(
        prompt=prompt,
        schema=schema,
        driver=driver,
        role=role,
        workspace=workspace,
        model=model,
        gate=gate,
        cwd=cwd,
        auto_subscribe=auto_subscribe,
        notify_session_uri=notify_session_uri,
        events=events,
        continuous=continuous,
    )


async def parallel(
    items: Iterable[T],
    fn: Callable[[T], Awaitable[R]],
    max_concurrency: int = 6,
    fail_fast: bool = True,
) -> list[Any]:
    """Run ``fn(item)`` concurrently over ``items`` with a bounded pool, preserving order."""
    item_list = list(items)
    if not item_list:
        return []
    if max_concurrency <= 0:
        max_concurrency = 1

    sem = asyncio.Semaphore(max_concurrency)
    results: list[Any] = [None] * len(item_list)

    async def _worker(index: int, item: T) -> None:
        async with sem:
            if fail_fast:
                results[index] = await fn(item)
            else:
                try:
                    results[index] = await fn(item)
                except Exception as exc:  # noqa: BLE001
                    results[index] = {"error": str(exc), "index": index}

    tasks = [asyncio.create_task(_worker(i, item)) for i, item in enumerate(item_list)]
    if fail_fast:
        try:
            await asyncio.gather(*tasks)
        except Exception:
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
    else:
        await asyncio.gather(*tasks)

    return results


async def pipeline(
    items: Iterable[T],
    fn: Callable[[T], Awaitable[R]],
) -> list[R]:
    """Run ``fn(item)`` sequentially across ``items``, returning results in order."""
    out: list[R] = []
    for item in items:
        out.append(await fn(item))
    return out


def _render_template(template: str, item: dict[str, Any]) -> str:
    rendered = template
    for key, value in item.items():
        rendered = rendered.replace("{" + str(key) + "}", str(value))
    return rendered


def _load_items(items_or_csv: Sequence[dict[str, Any]] | str | Path) -> list[dict[str, Any]]:
    if isinstance(items_or_csv, (str, Path)):
        path = Path(items_or_csv)
        with path.open("r", encoding="utf-8", newline="") as handle:
            return [dict(row) for row in csv.DictReader(handle)]
    return [dict(item) for item in items_or_csv]


async def fanout(
    items_or_csv: Sequence[dict[str, Any]] | str | Path,
    prompt_template: str,
    *,
    driver: str = "codex",
    schema: dict[str, Any] | None = None,
    max_concurrency: int = 6,
    fail_fast: bool = False,
    workspace: str = "shared",
    gate: dict[str, Any] | str | None = None,
) -> list[Any]:
    """Fan out a prompt template over inline dicts or a CSV file with bounded concurrency."""
    items = _load_items(items_or_csv)

    async def _run_item(item: dict[str, Any]) -> Any:
        prompt = _render_template(prompt_template, item)
        return await agent(
            prompt,
            schema=schema,
            driver=driver,
            workspace=workspace,
            gate=gate,
        )

    return await parallel(items, _run_item, max_concurrency=max_concurrency, fail_fast=fail_fast)


async def search_transcripts(query: str, limit: int = 20) -> list[dict[str, Any]]:
    """Query normalized cross-harness transcripts via ``agents search``."""
    resp = await _run_cli(["search", query, "--limit", str(limit), "--json"])
    if isinstance(resp, dict) and isinstance(resp.get("hits"), list):
        return resp["hits"]
    return resp if isinstance(resp, list) else []


async def handoff(session_uri: str, target_driver: str = "", budget: int = 4000) -> dict[str, Any]:
    """Export a token-budgeted cross-harness handoff packet via ``agents handoff``."""
    args = ["handoff", session_uri, "--budget", str(budget), "--json"]
    if target_driver:
        args.extend(["--driver", target_driver])
    resp = await _run_cli(args)
    return resp if isinstance(resp, dict) else {"packet": resp}


__all__ = [
    "AgentHandle",
    "LAPCommandError",
    "PhaseContext",
    "agent",
    "agents_bin",
    "fanout",
    "handoff",
    "parallel",
    "phase",
    "pipeline",
    "search_transcripts",
    "workflow_args",
]
