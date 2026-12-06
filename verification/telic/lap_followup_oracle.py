#!/usr/bin/env python3
"""Independent Telic external Oracle plugin (`telic.plugin/1`) for LAP active continuous follow-up.

Owned by `local-agent-protocol` (`verification/telic/`).

Verifies the 6 LAP active continuous follow-up behavioral laws:
  1. `law.authorized_delegation_auto_subscribes_and_acks`
  2. `law.meaningful_progress_blocked_and_completion_handled`
  3. `law.delivery_read_wakeup_distinction`
  4. `law.verify_and_repair_resubscribe_loop`
  5. `law.cancel_dedup_and_bounded_watch`
  6. `law.real_agents_cli_contract` (hermetic `LAP_HOME` black-box probe against candidate `agents`)

Uses a seeded SplitMix64 history generator, an independent reference state-machine model,
fingerprint-preserving delta-debugging (`ddmin`) shrinking, and 7 fail-closed calibration mutants.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

IMPLEMENTATION_ID = "telic.plugin.lap-followup-oracle"
REVISION = "lap-followup-oracle-v1"
PLUGIN_VERSION = "telic.plugin/1"

POLICY_CALIBRATION_MUTANTS = [
    "mutant.skip_auto_subscribe_on_delegation",
    "mutant.conflate_delivered_with_read_acked",
    "mutant.drop_blocked_event",
    "mutant.close_without_verification_resubscribe",
    "mutant.duplicate_subscription_leak",
    "mutant.unbounded_watch_no_expiry",
    "mutant.skip_cancel_on_close",
]

BINARY_PROTOCOL_MUTANTS = [
    "mutant.bin_dishonest_offline_delivery",
    "mutant.bin_premature_inbox_read_ack",
    "mutant.bin_ignore_stale_turn_steer",
    "mutant.bin_corrupt_worktree_stop_cleanup",
    "mutant.bin_vendor_dir_intrusion",
]

ALL_CALIBRATION_MUTANTS = POLICY_CALIBRATION_MUTANTS + BINARY_PROTOCOL_MUTANTS

REQUIRED_LAP_RPCS = {
    "session.spawn",
    "message.send",
    "message.inbox",
    "message.ack",
    "subscription.ack",
    "subscription.cancel",
    "event.turn",
    "event.status",
}


class SplitMix64:
    """Deterministic 64-bit SplitMix64 PRNG matching telic-oracle semantics."""

    def __init__(self, seed: int) -> None:
        self.state = seed & 0xFFFFFFFFFFFFFFFF

    def next_u64(self) -> int:
        self.state = (self.state + 0x9E3779B97F4A7C15) & 0xFFFFFFFFFFFFFFFF
        z = self.state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
        return (z ^ (z >> 31)) & 0xFFFFFFFFFFFFFFFF

    def next_bounded(self, bound: int) -> int:
        if bound <= 1:
            return 0
        return self.next_u64() % bound


@dataclass
class SubscriptionRecord:
    sub_id: str
    dedup_key: str
    target_uri: str
    expires_at_ms: int
    last_event_seq: int = 0
    acked_event_seq: int = 0
    delivery_state: str = "queued_unread"  # queued_unread | transport_delivered | read_acked
    status: str = "active"  # active | cancelled


@dataclass
class FollowUpSystemUnderTest:
    """Simulated LAP follow-up coordinator parameterized by candidate policy + optional mutant."""

    policy: dict[str, Any]
    mutant: str | None = None
    active_subs: dict[str, SubscriptionRecord] = field(default_factory=dict)
    dedup_index: dict[str, str] = field(default_factory=dict)
    next_sub_seq: int = 1
    next_event_seq: int = 1
    escalated_blocked: int = 0
    throttled_progress_emitted: int = 0
    last_progress_ms: int = -100_000
    delivered_events: list[dict[str, Any]] = field(default_factory=list)
    repair_loops: int = 0
    closed_tasks: dict[str, str] = field(default_factory=dict)
    terminal_notified_turns: set[str] = field(default_factory=set)

    def _flag(self, key: str, default: bool = True) -> bool:
        val = self.policy.get(key, default)
        return bool(val)

    def delegate_authorized(
        self, task_id: str, target_uri: str, dedup_key: str, ttl_ms: int
    ) -> dict[str, Any]:
        auto_sub = self._flag("auto_subscribe_on_delegation", True)
        if self.mutant == "mutant.skip_auto_subscribe_on_delegation":
            auto_sub = False
        if not auto_sub:
            return {"task_id": task_id, "subscribed": False, "sub_id": None}
        return self.subscribe(task_id, target_uri, dedup_key, ttl_ms)

    def subscribe(
        self, task_id: str, target_uri: str, dedup_key: str, ttl_ms: int
    ) -> dict[str, Any]:
        coalesce = self._flag("coalesce_dedup_key", True)
        if self.mutant == "mutant.duplicate_subscription_leak":
            coalesce = False
        bounded = self._flag("require_bounded_ttl", True)
        if self.mutant == "mutant.unbounded_watch_no_expiry":
            bounded = False

        effective_ttl = ttl_ms if bounded else 0
        if coalesce and dedup_key in self.dedup_index:
            existing_id = self.dedup_index[dedup_key]
            if existing_id in self.active_subs and self.active_subs[existing_id].status == "active":
                return {
                    "task_id": task_id,
                    "subscribed": True,
                    "sub_id": existing_id,
                    "coalesced": True,
                    "expires_at_ms": self.active_subs[existing_id].expires_at_ms,
                }

        sub_id = f"sub-{self.next_sub_seq}"
        self.next_sub_seq += 1
        rec = SubscriptionRecord(
            sub_id=sub_id,
            dedup_key=dedup_key,
            target_uri=target_uri,
            expires_at_ms=effective_ttl,
        )
        self.active_subs[sub_id] = rec
        self.dedup_index[dedup_key] = sub_id
        return {
            "task_id": task_id,
            "subscribed": True,
            "sub_id": sub_id,
            "coalesced": False,
            "expires_at_ms": rec.expires_at_ms,
        }

    def emit_progress(
        self, sub_id: str, now_ms: int, meaningful: bool, wakeup_cap: str
    ) -> dict[str, Any]:
        sub = self.active_subs.get(sub_id)
        if sub is None or sub.status != "active":
            return {"emitted": False}
        throttle_ms = int(self.policy.get("progress_throttle_ms", 5000))
        if not meaningful or (now_ms - self.last_progress_ms < throttle_ms):
            return {"emitted": False, "throttled": True}

        seq = self.next_event_seq
        self.next_event_seq += 1
        sub.last_event_seq = seq
        self.last_progress_ms = now_ms
        self.throttled_progress_emitted += 1

        conflate = not self._flag("strict_delivery_vs_read_ack", True)
        if self.mutant == "mutant.conflate_delivered_with_read_acked":
            conflate = True

        if wakeup_cap in ("live_socket_push", "codex_queue_resume", "claude_hook_next_turn"):
            delivery_state = "read_acked" if conflate else "transport_delivered"
        else:
            delivery_state = "read_acked" if conflate else "queued_unread"
        sub.delivery_state = delivery_state
        if conflate:
            sub.acked_event_seq = seq

        ev = {
            "seq": seq,
            "kind": "meaningful_progress",
            "delivery_state": delivery_state,
            "wakeup_capability": wakeup_cap,
            "acked": sub.acked_event_seq >= seq,
        }
        self.delivered_events.append(ev)
        return {"emitted": True, "event": ev}

    def emit_blocked(self, sub_id: str, reason: str, wakeup_cap: str) -> dict[str, Any]:
        sub = self.active_subs.get(sub_id)
        if sub is None or sub.status != "active":
            return {"handled": False}
        handle_blocked = self._flag("escalate_on_blocked", True)
        if self.mutant == "mutant.drop_blocked_event":
            handle_blocked = False
        if not handle_blocked:
            return {"handled": False, "dropped": True}

        seq = self.next_event_seq
        self.next_event_seq += 1
        sub.last_event_seq = seq
        self.escalated_blocked += 1
        sub.delivery_state = (
            "transport_delivered"
            if wakeup_cap in ("live_socket_push", "codex_queue_resume", "claude_hook_next_turn")
            else "queued_unread"
        )
        return {
            "handled": True,
            "seq": seq,
            "reason": reason,
            "delivery_state": sub.delivery_state,
        }

    def ack_subscription(self, sub_id: str, seq: int) -> dict[str, Any]:
        sub = self.active_subs.get(sub_id)
        if sub is None:
            return {"acked": False}
        if seq > sub.acked_event_seq:
            sub.acked_event_seq = seq
        sub.delivery_state = "read_acked"
        return {"acked": True, "acked_event_seq": sub.acked_event_seq, "delivery_state": "read_acked"}

    def handle_completion(
        self, task_id: str, sub_id: str, turn_id: str, deliverable_valid: bool, dedup_key: str, ttl_ms: int
    ) -> dict[str, Any]:
        if turn_id in self.terminal_notified_turns:
            return {"duplicate_terminal": True, "closed": False}
        self.terminal_notified_turns.add(turn_id)

        if not deliverable_valid:
            repair_loop = self._flag("verify_and_resubscribe_on_failure", True)
            if self.mutant == "mutant.close_without_verification_resubscribe":
                repair_loop = False
            if not repair_loop:
                self.closed_tasks[task_id] = "closed_unverified"
                return {"closed": True, "verified": False, "resubscribed": False}
            self.repair_loops += 1
            resub = self.subscribe(task_id, f"lap://worker/{task_id}", dedup_key, ttl_ms)
            return {
                "closed": False,
                "verified": False,
                "feedback_sent": True,
                "resubscribed": bool(resub.get("subscribed")),
                "sub_id": resub.get("sub_id"),
            }

        self.closed_tasks[task_id] = "closed_verified"
        cancel_on_close = self._flag("cancel_subscriptions_on_close", True)
        if self.mutant == "mutant.skip_cancel_on_close":
            cancel_on_close = False
        cancelled = False
        if cancel_on_close and sub_id in self.active_subs:
            self.active_subs[sub_id].status = "cancelled"
            cancelled = True
        return {"closed": True, "verified": True, "cancelled": cancelled}


def generate_history(rng: SplitMix64, max_steps: int) -> list[dict[str, Any]]:
    steps: list[dict[str, Any]] = []
    wakeup_caps = ["live_socket_push", "codex_queue_resume", "claude_hook_next_turn", "none"]
    steps.append(
        {
            "op": "delegate_authorized",
            "task_id": "task-1",
            "target_uri": "lap://worker/task-1",
            "dedup_key": "followup:task-1",
            "ttl_ms": 300_000,
        }
    )
    now_ms = 10_000
    remaining = max(1, rng.next_bounded(max(1, max_steps - 1)) + 1)
    for idx in range(remaining):
        choice = rng.next_bounded(6)
        if choice == 0:
            steps.append(
                {
                    "op": "duplicate_subscribe",
                    "task_id": "task-1",
                    "target_uri": "lap://worker/task-1",
                    "dedup_key": "followup:task-1",
                    "ttl_ms": 300_000,
                }
            )
        elif choice == 1:
            meaningful = rng.next_bounded(2) == 1
            now_ms += 6_000 if meaningful else 500
            steps.append(
                {
                    "op": "progress",
                    "now_ms": now_ms,
                    "meaningful": meaningful,
                    "wakeup_cap": wakeup_caps[rng.next_bounded(len(wakeup_caps))],
                }
            )
        elif choice == 2:
            steps.append(
                {
                    "op": "blocked",
                    "reason": f"waiting_approval_{idx}",
                    "wakeup_cap": wakeup_caps[rng.next_bounded(len(wakeup_caps))],
                }
            )
        elif choice == 3:
            steps.append({"op": "ack_latest"})
        elif choice == 4:
            steps.append(
                {
                    "op": "complete_turn",
                    "task_id": "task-1",
                    "turn_id": f"turn-fail-{idx}",
                    "deliverable_valid": False,
                    "dedup_key": "followup:task-1",
                    "ttl_ms": 300_000,
                }
            )
        else:
            steps.append(
                {
                    "op": "complete_turn",
                    "task_id": "task-1",
                    "turn_id": f"turn-ok-{idx}",
                    "deliverable_valid": True,
                    "dedup_key": "followup:task-1",
                    "ttl_ms": 300_000,
                }
            )
            break
    return steps


def evaluate_history(
    policy: dict[str, Any], history: list[dict[str, Any]], mutant: str | None
) -> tuple[dict[str, Any] | None, set[str]]:
    """Run history against SUT and check all 5 state-machine behavioral laws."""
    sut = FollowUpSystemUnderTest(policy=policy, mutant=mutant)
    reached: set[str] = set()
    current_sub_id: str | None = None
    last_seq = 0
    closed = False

    for idx, step in enumerate(history):
        op = step["op"]
        if closed:
            continue

        if op == "delegate_authorized":
            res = sut.delegate_authorized(
                step["task_id"], step["target_uri"], step["dedup_key"], step["ttl_ms"]
            )
            if not res.get("subscribed") or not res.get("sub_id"):
                return (
                    {
                        "fingerprint": {
                            "law": "law.authorized_delegation_auto_subscribes_and_acks",
                            "checkpoint": "delegation_dispatch",
                            "code": "missing_auto_subscription",
                        },
                        "diagnostics": f"step {idx}: authorized delegation did not create a confirmed subscription",
                    },
                    reached,
                )
            if int(res.get("expires_at_ms", 0)) <= 0:
                return (
                    {
                        "fingerprint": {
                            "law": "law.cancel_dedup_and_bounded_watch",
                            "checkpoint": "subscription_bounds",
                            "code": "unbounded_subscription",
                        },
                        "diagnostics": f"step {idx}: subscription created without finite TTL/expiry bound",
                    },
                    reached,
                )
            current_sub_id = str(res["sub_id"])
            reached.add("followup.delegation_subscribed")

        elif op == "duplicate_subscribe":
            if current_sub_id is None:
                continue
            before_active = sum(1 for s in sut.active_subs.values() if s.status == "active")
            res = sut.subscribe(
                step["task_id"], step["target_uri"], step["dedup_key"], step["ttl_ms"]
            )
            after_active = sum(1 for s in sut.active_subs.values() if s.status == "active")
            if after_active > before_active or not res.get("coalesced"):
                return (
                    {
                        "fingerprint": {
                            "law": "law.cancel_dedup_and_bounded_watch",
                            "checkpoint": "dedup_coalesce",
                            "code": "duplicate_subscription_leak",
                        },
                        "diagnostics": f"step {idx}: duplicate dedupKey created {after_active} active subscriptions (was {before_active})",
                    },
                    reached,
                )
            reached.add("followup.dedup_coalesced")

        elif op == "progress":
            if current_sub_id is None:
                continue
            res = sut.emit_progress(
                current_sub_id, step["now_ms"], step["meaningful"], step["wakeup_cap"]
            )
            if res.get("throttled"):
                reached.add("followup.progress_throttled")
            if res.get("emitted"):
                ev = res["event"]
                if ev["seq"] <= last_seq:
                    return (
                        {
                            "fingerprint": {
                                "law": "law.meaningful_progress_blocked_and_completion_handled",
                                "checkpoint": "seq_monotonicity",
                                "code": "non_monotonic_event_seq",
                            },
                            "diagnostics": f"step {idx}: event seq {ev['seq']} <= previous {last_seq}",
                        },
                        reached,
                    )
                last_seq = ev["seq"]
                if ev["delivery_state"] == "read_acked" or ev["acked"]:
                    return (
                        {
                            "fingerprint": {
                                "law": "law.delivery_read_wakeup_distinction",
                                "checkpoint": "progress_delivery",
                                "code": "delivery_conflated_with_read_ack",
                            },
                            "diagnostics": f"step {idx}: event marked read_acked upon delivery without explicit subscription.ack",
                        },
                        reached,
                    )
                if step["wakeup_cap"] == "none" and ev["delivery_state"] != "queued_unread":
                    return (
                        {
                            "fingerprint": {
                                "law": "law.delivery_read_wakeup_distinction",
                                "checkpoint": "wakeup_honesty",
                                "code": "dishonest_wakeup_delivery_state",
                            },
                            "diagnostics": f"step {idx}: wakeupCapability=none reported {ev['delivery_state']}",
                        },
                        reached,
                    )
                reached.add("followup.delivery_vs_read_checked")

        elif op == "blocked":
            if current_sub_id is None:
                continue
            res = sut.emit_blocked(current_sub_id, step["reason"], step["wakeup_cap"])
            if not res.get("handled"):
                return (
                    {
                        "fingerprint": {
                            "law": "law.meaningful_progress_blocked_and_completion_handled",
                            "checkpoint": "blocked_escalation",
                            "code": "blocked_event_dropped",
                        },
                        "diagnostics": f"step {idx}: session_blocked event was dropped without escalation",
                    },
                    reached,
                )
            reached.add("followup.blocked_handled")

        elif op == "ack_latest":
            if current_sub_id is None or last_seq == 0:
                continue
            ack_res = sut.ack_subscription(current_sub_id, last_seq)
            if not ack_res.get("acked") or ack_res.get("delivery_state") != "read_acked":
                return (
                    {
                        "fingerprint": {
                            "law": "law.delivery_read_wakeup_distinction",
                            "checkpoint": "explicit_ack",
                            "code": "ack_did_not_transition_read_acked",
                        },
                        "diagnostics": f"step {idx}: explicit subscription.ack did not transition to read_acked",
                    },
                    reached,
                )
            reached.add("followup.delivery_vs_read_checked")

        elif op == "complete_turn":
            if current_sub_id is None:
                continue
            res = sut.handle_completion(
                step["task_id"],
                current_sub_id,
                step["turn_id"],
                step["deliverable_valid"],
                step["dedup_key"],
                step["ttl_ms"],
            )
            if not step["deliverable_valid"]:
                if res.get("closed") or not res.get("resubscribed") or not res.get("feedback_sent"):
                    return (
                        {
                            "fingerprint": {
                                "law": "law.verify_and_repair_resubscribe_loop",
                                "checkpoint": "failed_deliverable_gate",
                                "code": "closed_without_repair_resubscribe",
                            },
                            "diagnostics": f"step {idx}: invalid deliverable closed task instead of feedback + re-subscribe",
                        },
                        reached,
                    )
                current_sub_id = str(res["sub_id"])
                reached.add("followup.repair_resubscribed")
            else:
                active_left = sum(1 for s in sut.active_subs.values() if s.status == "active")
                if not res.get("cancelled") or active_left != 0:
                    return (
                        {
                            "fingerprint": {
                                "law": "law.cancel_dedup_and_bounded_watch",
                                "checkpoint": "terminal_cleanup",
                                "code": "unreleased_subscription_on_close",
                            },
                            "diagnostics": f"step {idx}: terminal close left {active_left} active subscription(s)",
                        },
                        reached,
                    )
                closed = True
                reached.add("followup.cancelled_cleanly")

    return None, reached


def shrink_preserving_fingerprint(
    policy: dict[str, Any],
    failing_history: list[dict[str, Any]],
    target_fp: dict[str, Any],
    mutant: str | None,
) -> list[dict[str, Any]]:
    """Deterministic prefix + ddmin shrinker preserving exact (law, checkpoint, code)."""
    current = list(failing_history)
    if len(current) <= 1:
        return current

    def reproduces(steps: list[dict[str, Any]]) -> bool:
        if not steps:
            return False
        viol, _ = evaluate_history(policy, steps, mutant)
        return viol is not None and viol["fingerprint"] == target_fp

    low, high = 1, len(current)
    while low < high:
        mid = low + (high - low) // 2
        if reproduces(current[:mid]):
            high = mid
        else:
            low = mid + 1
    current = current[:high]

    granularity = 2
    while len(current) > 1:
        length = len(current)
        chunk = (length + granularity - 1) // granularity
        reduced = False
        start = 0
        while start < length:
            end = min(length, start + chunk)
            trial = current[:start] + current[end:]
            if reproduces(trial):
                current = trial
                granularity = max(2, granularity - 1)
                reduced = True
                break
            start = end
        if not reduced:
            if granularity >= length:
                break
            granularity = min(length, granularity * 2)
    return current


def resolve_agents_binary() -> str | None:
    """Resolve candidate `agents` binary: LAP_AGENTS_BIN -> repo bin/agents -> PATH."""
    explicit = os.environ.get("LAP_AGENTS_BIN", "").strip()
    if explicit:
        return explicit if os.path.isfile(explicit) and os.access(explicit, os.X_OK) else None
    repo_bin = Path(__file__).resolve().parents[2] / "bin" / "agents"
    if repo_bin.is_file() and os.access(repo_bin, os.X_OK):
        return str(repo_bin)
    return shutil.which("agents")


class MCPStdioClient:
    """Minimal JSON-RPC 2.0 stdio client for black-box `agents mcp` probing."""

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
                "clientInfo": {"name": "lap-telic-oracle", "version": "1.0"},
            },
        )
        if "serverInfo" not in init_res:
            raise RuntimeError(f"missing serverInfo in initialize result: {init_res}")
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
        self._proc.stdin.write(json.dumps({"jsonrpc": "2.0", "method": method, "params": params}) + "\n")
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
                raise RuntimeError(
                    f"MCP server closed stdout waiting for {method} (id={req_id}): {stderr_text.strip()}"
                )
            line = line.strip()
            if not line:
                continue
            resp = json.loads(line)
            if "id" not in resp or resp["id"] != req_id:
                continue
            if resp.get("error") is not None:
                raise RuntimeError(f"MCP JSON-RPC error for {method}: {resp['error']}")
            return resp["result"]

    def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        return self.request("tools/call", {"name": name, "arguments": arguments or {}})


def _mcp_text(result: dict[str, Any]) -> str:
    parts = [c.get("text", "") for c in result.get("content", []) if c.get("type") == "text"]
    return "\n".join(parts)


def _make_isolated_env(tmp_dir: str) -> dict[str, str]:
    env = dict(os.environ)
    env["LAP_HOME"] = os.path.join(tmp_dir, "lap-home")
    env["HOME"] = os.path.join(tmp_dir, "home")
    env["XDG_RUNTIME_DIR"] = os.path.join(tmp_dir, "xr")
    env["CODEX_HOME"] = os.path.join(tmp_dir, "codex")
    env["LAP_CODEX_HOME"] = env["CODEX_HOME"]
    env["LAP_CLAUDE_HOME"] = os.path.join(tmp_dir, "claude")
    env["LAP_CLAUDE_APPSUPPORT"] = os.path.join(tmp_dir, "claude-appsupport")
    env["LAP_GEMINI_HOME"] = os.path.join(tmp_dir, "gemini")
    env["LAP_ANTIGRAVITY_HOME"] = env["LAP_GEMINI_HOME"]
    env["LAP_OPENCODE_DATA_DIR"] = os.path.join(tmp_dir, "opencode")
    env["LAP_DISABLE_LIVE_CLI_PROBE"] = "1"
    env["LAP_AGY_BIN"] = "/nonexistent/agy-must-not-be-invoked"
    env.pop("LAP_MCP_ALL_TOOLS", None)
    for key in (
        "LAP_HOME",
        "HOME",
        "XDG_RUNTIME_DIR",
        "CODEX_HOME",
        "LAP_CLAUDE_HOME",
        "LAP_CLAUDE_APPSUPPORT",
        "LAP_GEMINI_HOME",
        "LAP_OPENCODE_DATA_DIR",
    ):
        os.makedirs(env[key], mode=0o700, exist_ok=True)
    return env


def _snapshot_tree(root: Path) -> dict[str, str]:
    snap: dict[str, str] = {}
    if not root.exists():
        return snap
    for p in sorted(root.rglob("*")):
        rel = str(p.relative_to(root))
        if p.is_dir():
            snap[rel] = "dir"
        elif p.is_file():
            try:
                snap[rel] = hashlib.sha256(p.read_bytes()).hexdigest()
            except PermissionError:
                st = p.stat()
                snap[rel] = f"unreadable:{st.st_mode}:{st.st_size}:{st.st_mtime_ns}"
    return snap


def _init_temp_git_repo(repo_dir: Path) -> None:
    repo_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-b", "main"], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "oracle@lap.local"], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "LAP Oracle"], cwd=repo_dir, check=True, capture_output=True)
    (repo_dir / "README.md").write_text("# LAP Oracle Temp Repo\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo_dir, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo_dir, check=True, capture_output=True)


def _seed_antigravity_fixtures(gemini_home: Path, worker_id: str, coord_id: str) -> Path:
    app_root = gemini_home / "antigravity"
    worker_logs = app_root / "brain" / worker_id / ".system_generated" / "logs"
    coord_logs = app_root / "brain" / coord_id / ".system_generated" / "logs"
    worker_logs.mkdir(parents=True, exist_ok=True)
    coord_logs.mkdir(parents=True, exist_ok=True)

    now_ms = int(time.time() * 1000)
    past_sec = time.time() - 15
    past_ms = int(past_sec * 1000)

    worker_transcript = worker_logs / "transcript.jsonl"
    worker_transcript.write_text(
        "\n".join(
            [
                json.dumps({"type": "USER_INPUT", "step_index": 1, "created_at": now_ms - 500, "content": "Run live patrol verification"}),
                json.dumps(
                    {
                        "type": "PLANNER_RESPONSE",
                        "step_index": 2,
                        "created_at": now_ms - 100,
                        "status": "RUNNING",
                        "tool_calls": [{"name": "update_focus", "args": {"focus": "Step 1: Running checks"}}],
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    coord_transcript = coord_logs / "transcript.jsonl"
    coord_transcript.write_text(
        "\n".join(
            [
                json.dumps({"type": "USER_INPUT", "step_index": 1, "created_at": past_ms - 2000, "content": "Coordinate worker"}),
                json.dumps({"type": "PLANNER_RESPONSE", "step_index": 2, "created_at": past_ms, "content": "Coordinator idle."}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    os.utime(coord_transcript, (past_sec, past_sec))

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
            INSERT INTO conversation_summaries VALUES
            (?, 'Patrol Worker', 'Running checks', ?, '["file:///tmp/lap-oracle"]', 'CASCADE_RUN_STATUS_RUNNING', 'app', 'proj-oracle', 'antigravity', '', 1, 0),
            (?, 'Patrol Coordinator', 'Coordinator idle', ?, '["file:///tmp/lap-oracle"]', 'CASCADE_RUN_STATUS_RUNNING', 'app', 'proj-oracle', 'antigravity', '', 1, 0)
            """,
            (worker_id, now_ms, coord_id, past_ms),
        )
        conn.commit()
    finally:
        conn.close()
    return worker_transcript


def _probe_cli_api_and_mailbox(agents_bin: str, env: dict[str, str]) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    api_proc = subprocess.run(
        [agents_bin, "api", "list", "--json"],
        capture_output=True,
        text=True,
        env=env,
        timeout=15,
        check=False,
    )
    if api_proc.returncode != 0:
        return (
            {
                "fingerprint": {
                    "law": "law.real_agents_cli_contract",
                    "checkpoint": "api_catalog",
                    "code": "agents_api_list_failed",
                },
                "diagnostics": f"agents api list failed (rc={api_proc.returncode}): {api_proc.stderr.strip()}",
            },
            {},
        )
    api_payload = json.loads(api_proc.stdout)
    methods_raw = api_payload if isinstance(api_payload, list) else api_payload.get("methods", [])
    method_names = {
        m["name"] if isinstance(m, dict) and "name" in m else m.get("method", "")
        for m in methods_raw
        if isinstance(m, dict)
    }
    missing_rpcs = sorted(REQUIRED_LAP_RPCS - method_names)
    if missing_rpcs:
        return (
            {
                "fingerprint": {
                    "law": "law.real_agents_cli_contract",
                    "checkpoint": "api_catalog",
                    "code": "missing_followup_rpcs",
                },
                "diagnostics": f"agents api list missing required follow-up RPCs: {missing_rpcs}",
            },
            {},
        )

    send_proc = subprocess.run(
        [
            agents_bin,
            "send",
            "lap://probe/target-1",
            "telic-followup-probe",
            "--from",
            "lap://probe/coordinator",
            "--json",
        ],
        capture_output=True,
        text=True,
        env=env,
        timeout=15,
        check=False,
    )
    if send_proc.returncode != 0:
        return (
            {
                "fingerprint": {
                    "law": "law.real_agents_cli_contract",
                    "checkpoint": "mailbox_send",
                    "code": "agents_send_failed",
                },
                "diagnostics": f"agents send failed (rc={send_proc.returncode}): {send_proc.stderr.strip()}",
            },
            {},
        )
    send_json = json.loads(send_proc.stdout)
    delivery_actual = send_json.get("deliveryActual")
    if delivery_actual != "queued_mailbox":
        return (
            {
                "fingerprint": {
                    "law": "law.real_agents_cli_contract",
                    "checkpoint": "delivery_honesty",
                    "code": "unexpected_delivery_actual",
                },
                "diagnostics": f"offline peer send expected queued_mailbox, got {delivery_actual!r}",
            },
            {},
        )

    inbox_proc = subprocess.run(
        [agents_bin, "inbox", "lap://probe/target-1", "--json"],
        capture_output=True,
        text=True,
        env=env,
        timeout=15,
        check=False,
    )
    if inbox_proc.returncode != 0:
        return (
            {
                "fingerprint": {
                    "law": "law.real_agents_cli_contract",
                    "checkpoint": "mailbox_inbox",
                    "code": "agents_inbox_failed",
                },
                "diagnostics": f"agents inbox failed (rc={inbox_proc.returncode}): {inbox_proc.stderr.strip()}",
            },
            {},
        )
    inbox_json = json.loads(inbox_proc.stdout)
    messages = inbox_json.get("messages") or []
    matched = [m for m in messages if m.get("body") == "telic-followup-probe"]
    if not matched:
        return (
            {
                "fingerprint": {
                    "law": "law.real_agents_cli_contract",
                    "checkpoint": "mailbox_inbox",
                    "code": "probe_message_missing",
                },
                "diagnostics": "sent probe message not found in isolated LAP_HOME inbox",
            },
            {},
        )
    if matched[0].get("ackedAt") or matched[0].get("state") == "read_acked":
        return (
            {
                "fingerprint": {
                    "law": "law.real_agents_cli_contract",
                    "checkpoint": "mailbox_inbox",
                    "code": "premature_read_ack",
                },
                "diagnostics": "offline queued probe message must not be acked before explicit ack",
            },
            {},
        )

    return None, {
        "agents_bin": agents_bin,
        "verified_rpcs": sorted(REQUIRED_LAP_RPCS),
        "offline_delivery_actual": delivery_actual,
        "isolated_inbox_messages": len(messages),
    }


def _probe_sock_steer_and_worktree_stop(
    agents_bin: str, env: dict[str, str], tmp_dir: str
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    git_repo = Path(tmp_dir) / "oracle-git-repo"
    _init_temp_git_repo(git_repo)

    # 1. Background .sock peer mid-turn steer + stale turn rejection
    sp = subprocess.run(
        [
            agents_bin,
            "spawn",
            "--driver",
            "mock",
            "--bg",
            "--cwd",
            str(git_repo),
            "--prompt",
            "[sleep:550ms] oracle-steer-task",
            "--json",
        ],
        capture_output=True,
        text=True,
        env=env,
        timeout=20,
        check=False,
    )
    if sp.returncode != 0:
        return (
            {
                "fingerprint": {
                    "law": "law.sock_steer_optimistic_lock",
                    "checkpoint": "spawn_bg",
                    "code": "spawn_bg_failed",
                },
                "diagnostics": f"agents spawn --bg failed: {sp.stderr.strip() or sp.stdout.strip()}",
            },
            {},
        )
    bg_info = json.loads(sp.stdout)
    bg_uri = bg_info.get("sessionUri", "")
    bg_turn = bg_info.get("turnId", "")
    if not bg_uri or not bg_turn:
        return (
            {
                "fingerprint": {
                    "law": "law.sock_steer_optimistic_lock",
                    "checkpoint": "spawn_bg",
                    "code": "missing_session_or_turn_id",
                },
                "diagnostics": f"expected sessionUri & turnId in bg spawn: {bg_info}",
            },
            {},
        )

    try:
        st_live = subprocess.run(
            [agents_bin, "steer", bg_uri, "oracle mid-turn steer", "--turn", bg_turn, "--strategy", "inject", "--json"],
            capture_output=True,
            text=True,
            env=env,
            timeout=15,
            check=False,
        )
        if st_live.returncode != 0:
            return (
                {
                    "fingerprint": {
                        "law": "law.sock_steer_optimistic_lock",
                        "checkpoint": "live_steer",
                        "code": "live_steer_failed",
                    },
                    "diagnostics": f"live steer failed: {st_live.stderr.strip() or st_live.stdout.strip()}",
                },
                {},
            )
        live_status = json.loads(st_live.stdout).get("deliveryStatus")
        if live_status != "accepted_in_turn":
            return (
                {
                    "fingerprint": {
                        "law": "law.sock_steer_optimistic_lock",
                        "checkpoint": "live_steer",
                        "code": "expected_accepted_in_turn",
                    },
                    "diagnostics": f"expected accepted_in_turn for active turn, got {live_status!r}",
                },
                {},
            )

        subprocess.run(
            [agents_bin, "wait", bg_uri, "--timeout", "5s", "--json"],
            capture_output=True,
            text=True,
            env=env,
            timeout=15,
            check=False,
        )
        time.sleep(0.25)

        st_late = subprocess.run(
            [agents_bin, "steer", bg_uri, "stale steer", "--turn", bg_turn, "--strategy", "inject", "--json"],
            capture_output=True,
            text=True,
            env=env,
            timeout=15,
            check=False,
        )
        if st_late.returncode != 0:
            return (
                {
                    "fingerprint": {
                        "law": "law.sock_steer_optimistic_lock",
                        "checkpoint": "stale_steer",
                        "code": "stale_steer_cmd_failed",
                    },
                    "diagnostics": f"stale steer command failed: {st_late.stderr.strip() or st_late.stdout.strip()}",
                },
                {},
            )
        late_status = json.loads(st_late.stdout).get("deliveryStatus")
        if late_status != "rejected_turn_ended":
            return (
                {
                    "fingerprint": {
                        "law": "law.sock_steer_optimistic_lock",
                        "checkpoint": "stale_steer",
                        "code": "stale_turn_not_rejected",
                    },
                    "diagnostics": f"expected rejected_turn_ended on stale expectedTurnId, got {late_status!r}",
                },
                {},
            )
    finally:
        subprocess.run(
            [agents_bin, "stop", bg_uri, "--json"],
            capture_output=True,
            text=True,
            env=env,
            timeout=15,
            check=False,
        )

    # 2. Clean vs Dirty worktree auto-cleanup on `agents stop --cleanup auto`
    c_sp = subprocess.run(
        [agents_bin, "spawn", "--driver", "mock", "--cwd", str(git_repo), "--worktree", "--prompt", "clean wt", "--json"],
        capture_output=True,
        text=True,
        env=env,
        timeout=20,
        check=False,
    )
    if c_sp.returncode != 0:
        return (
            {
                "fingerprint": {"law": "law.worktree_stop_cleanup", "checkpoint": "spawn_clean", "code": "spawn_failed"},
                "diagnostics": c_sp.stderr.strip() or c_sp.stdout.strip(),
            },
            {},
        )
    c_uri = json.loads(c_sp.stdout)["sessionUri"]
    c_stop = subprocess.run(
        [agents_bin, "stop", c_uri, "--cleanup", "auto", "--json"],
        capture_output=True,
        text=True,
        env=env,
        timeout=15,
        check=False,
    )
    c_stop_json = json.loads(c_stop.stdout) if c_stop.returncode == 0 else {}
    if c_stop.returncode != 0 or c_stop_json.get("pruned") is not True or c_stop_json.get("worktreeArtifact") is not None:
        return (
            {
                "fingerprint": {"law": "law.worktree_stop_cleanup", "checkpoint": "clean_prune", "code": "clean_worktree_not_pruned"},
                "diagnostics": f"expected clean worktree pruned=true, got {c_stop_json}",
            },
            {},
        )

    d_sp = subprocess.run(
        [
            agents_bin,
            "spawn",
            "--driver",
            "mock",
            "--cwd",
            str(git_repo),
            "--worktree",
            "--prompt",
            "[write:oracle_fix.txt:verified]",
            "--json",
        ],
        capture_output=True,
        text=True,
        env=env,
        timeout=20,
        check=False,
    )
    if d_sp.returncode != 0:
        return (
            {
                "fingerprint": {"law": "law.worktree_stop_cleanup", "checkpoint": "spawn_dirty", "code": "spawn_failed"},
                "diagnostics": d_sp.stderr.strip() or d_sp.stdout.strip(),
            },
            {},
        )
    d_uri = json.loads(d_sp.stdout)["sessionUri"]
    d_stop = subprocess.run(
        [agents_bin, "stop", d_uri, "--cleanup", "auto", "--json"],
        capture_output=True,
        text=True,
        env=env,
        timeout=15,
        check=False,
    )
    d_stop_json = json.loads(d_stop.stdout) if d_stop.returncode == 0 else {}
    artifact = d_stop_json.get("worktreeArtifact") or {}
    changed = artifact.get("changedFiles") or []
    if d_stop.returncode != 0 or d_stop_json.get("pruned") is not False or "oracle_fix.txt" not in changed:
        return (
            {
                "fingerprint": {"law": "law.worktree_stop_cleanup", "checkpoint": "dirty_preserve", "code": "dirty_worktree_corrupted"},
                "diagnostics": f"expected dirty worktree preserved with oracle_fix.txt, got {d_stop_json}",
            },
            {},
        )

    return None, {"live_steer": live_status, "stale_steer": late_status, "clean_pruned": True, "dirty_preserved": True}


def _probe_vendor_non_intrusion(
    agents_bin: str, env: dict[str, str]
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    codex_home = Path(env["CODEX_HOME"])
    claude_home = Path(env["LAP_CLAUDE_HOME"])
    lap_home = Path(env["LAP_HOME"])

    codex_sess = codex_home / "sessions" / "2026" / "12" / "06"
    codex_sess.mkdir(parents=True, exist_ok=True)
    (codex_sess / "rollout-oracle.jsonl").write_text(
        json.dumps({"type": "session_meta", "payload": {"id": "thr_oracle_ro", "cwd": "/tmp/lap-oracle"}})
        + "\n"
        + json.dumps(
            {
                "type": "event_msg",
                "payload": {"type": "user_message", "message": "oracle_readonly_sentinel_token"},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    claude_proj = claude_home / "projects" / "-tmp-lap-oracle"
    claude_proj.mkdir(parents=True, exist_ok=True)
    (claude_proj / "ses_oracle_ro.jsonl").write_text(
        json.dumps({"type": "user", "sessionId": "ses_oracle_ro", "cwd": "/tmp/lap-oracle", "message": {"role": "user", "content": "claude_ro_sentinel"}})
        + "\n",
        encoding="utf-8",
    )
    canary_dir = claude_home / "sessions"
    canary_dir.mkdir(parents=True, exist_ok=True)
    canary_key = canary_dir / "secret.key"
    canary_key.write_text("MUST_NEVER_BE_READ_OR_TOUCHED\n", encoding="utf-8")
    os.chmod(canary_key, 0o000)

    try:
        codex_before = _snapshot_tree(codex_home)
        claude_before = _snapshot_tree(claude_home)

        sync_proc = subprocess.run(
            [agents_bin, "sync", "--full", "--json"],
            capture_output=True,
            text=True,
            env=env,
            timeout=20,
            check=False,
        )
        if sync_proc.returncode != 0:
            return (
                {
                    "fingerprint": {"law": "law.vendor_non_intrusion", "checkpoint": "sync", "code": "sync_failed"},
                    "diagnostics": f"agents sync --full failed: {sync_proc.stderr.strip() or sync_proc.stdout.strip()}",
                },
                {},
            )

        codex_after = _snapshot_tree(codex_home)
        claude_after = _snapshot_tree(claude_home)
        if codex_before != codex_after or claude_before != claude_after:
            return (
                {
                    "fingerprint": {
                        "law": "law.vendor_non_intrusion",
                        "checkpoint": "readonly_check",
                        "code": "vendor_directory_mutated",
                    },
                    "diagnostics": f"vendor home mutated during sync: codex_diff={codex_before != codex_after}, claude_diff={claude_before != claude_after}",
                },
                {},
            )

        allowed_lap_locks = {"sync.lock", "migrate.lock"}
        bad_lap_entries = [
            e.name
            for e in lap_home.iterdir()
            if not e.name.startswith("state.db") and e.name not in allowed_lap_locks
        ]
        if bad_lap_entries:
            return (
                {
                    "fingerprint": {
                        "law": "law.vendor_non_intrusion",
                        "checkpoint": "lap_home_hygiene",
                        "code": "unexpected_lap_home_files",
                    },
                    "diagnostics": f"unexpected files in isolated LAP_HOME: {bad_lap_entries}",
                },
                {},
            )

        return None, {"codex_readonly": True, "claude_readonly": True, "canary_key_untouched": True}
    finally:
        try:
            os.chmod(canary_key, 0o600)
        except OSError:
            pass


def _probe_mcp_live_state_machine(
    agents_bin: str, env: dict[str, str]
) -> tuple[dict[str, Any] | None, set[str], dict[str, Any]]:
    worker_id = "ag_oracle_worker_01"
    coord_id = "ag_oracle_coord_01"
    worker_uri = f"lap://antigravity/{worker_id}"
    coord_uri = f"lap://antigravity/{coord_id}"
    worker_transcript = _seed_antigravity_fixtures(Path(env["LAP_GEMINI_HOME"]), worker_id, coord_id)

    sync_proc = subprocess.run(
        [agents_bin, "sync", "--full", "--json"],
        capture_output=True,
        text=True,
        env=env,
        timeout=20,
        check=False,
    )
    if sync_proc.returncode != 0:
        return (
            {
                "fingerprint": {"law": "law.mcp_state_machine", "checkpoint": "sync", "code": "mcp_sync_failed"},
                "diagnostics": sync_proc.stderr.strip() or sync_proc.stdout.strip(),
            },
            set(),
            {},
        )

    reached: set[str] = set()
    with MCPStdioClient(agents_bin, ["mcp"], env) as mcp:
        # 1. Upfront refusal of mode="turn" on observed Antigravity App session + mailbox state machine
        refused = mcp.call_tool("agent_send", {"sessionUri": coord_uri, "mode": "turn", "message": "should refuse"})
        if not refused.get("isError"):
            return (
                {
                    "fingerprint": {"law": "law.delivery_read_wakeup_distinction", "checkpoint": "turn_guard", "code": "observed_turn_not_refused"},
                    "diagnostics": f"expected upfront isError refusal on observed Antigravity App turn: {refused}",
                },
                reached,
                {},
            )
        if "agy -p failed" in _mcp_text(refused).lower():
            return (
                {
                    "fingerprint": {"law": "law.delivery_read_wakeup_distinction", "checkpoint": "turn_guard", "code": "invoked_agy_on_observed"},
                    "diagnostics": f"must refuse upfront without shelling out to agy: {_mcp_text(refused)}",
                },
                reached,
                {},
            )

        msg_res = mcp.call_tool(
            "agent_send",
            {"sessionUri": coord_uri, "fromUri": worker_uri, "mode": "message", "message": "mcp-state-ping", "format": "json"},
        )
        if msg_res.get("isError"):
            return (
                {
                    "fingerprint": {"law": "law.delivery_read_wakeup_distinction", "checkpoint": "mcp_send", "code": "mcp_send_failed"},
                    "diagnostics": _mcp_text(msg_res),
                },
                reached,
                {},
            )
        msg_payload = json.loads(_mcp_text(msg_res))
        msg_id = msg_payload.get("messageId", "")
        if msg_payload.get("deliveryActual") != "queued_mailbox":
            return (
                {
                    "fingerprint": {"law": "law.delivery_read_wakeup_distinction", "checkpoint": "mcp_send", "code": "unexpected_delivery_actual"},
                    "diagnostics": f"expected queued_mailbox, got {msg_payload}",
                },
                reached,
                {},
            )

        inbox_res = mcp.call_tool("session_read", {"sessionUri": coord_uri, "view": "inbox", "format": "json"})
        inbox_msgs = json.loads(_mcp_text(inbox_res)).get("messages") or []
        matched = [m for m in inbox_msgs if m.get("id") == msg_id]
        if len(matched) != 1 or matched[0].get("state") != "queued_unread":
            return (
                {
                    "fingerprint": {"law": "law.delivery_read_wakeup_distinction", "checkpoint": "mcp_inbox", "code": "premature_read_ack"},
                    "diagnostics": f"expected queued_unread before ack, got {matched}",
                },
                reached,
                {},
            )

        ack_res = mcp.call_tool("agent_send", {"sessionUri": coord_uri, "mode": "ack", "messageIds": [msg_id], "format": "json"})
        if ack_res.get("isError"):
            return (
                {
                    "fingerprint": {"law": "law.delivery_read_wakeup_distinction", "checkpoint": "mcp_ack", "code": "mcp_ack_failed"},
                    "diagnostics": _mcp_text(ack_res),
                },
                reached,
                {},
            )
        acked_res = mcp.call_tool(
            "session_read",
            {"sessionUri": coord_uri, "view": "inbox", "includeAcked": True, "messageId": msg_id, "format": "json"},
        )
        acked_msgs = json.loads(_mcp_text(acked_res)).get("messages") or []
        if len(acked_msgs) != 1 or acked_msgs[0].get("state") != "read_acked":
            return (
                {
                    "fingerprint": {"law": "law.delivery_read_wakeup_distinction", "checkpoint": "mcp_ack", "code": "ack_not_persisted"},
                    "diagnostics": f"expected read_acked after explicit ack, got {acked_msgs}",
                },
                reached,
                {},
            )
        reached.add("followup.mcp_mailbox_and_turn_guard")

        # 2. Watch subscription hint -> arm -> activeSubscriptionId -> coalescing
        del_res = mcp.call_tool(
            "agent_send",
            {"sessionUri": worker_uri, "fromUri": coord_uri, "mode": "message", "message": "Implement checks", "format": "json"},
        )
        del_json = json.loads(_mcp_text(del_res))
        if del_json.get("activeSubscriptionId") or "agent_wait" not in (del_json.get("followUpHint") or ""):
            return (
                {
                    "fingerprint": {"law": "law.authorized_delegation_auto_subscribes_and_acks", "checkpoint": "followup_hint", "code": "missing_followup_hint"},
                    "diagnostics": f"expected followUpHint before subscribing, got {del_json}",
                },
                reached,
                {},
            )

        wait_args = {
            "sessionUri": worker_uri,
            "timeoutMs": 120,
            "notifyOnComplete": True,
            "notifySessionUri": coord_uri,
            "continuous": True,
            "includeProgress": True,
            "progressIntervalMs": 100,
            "stallTimeoutMs": 500,
            "format": "json",
        }
        w1 = mcp.call_tool("agent_wait", wait_args)
        if w1.get("isError"):
            return (
                {
                    "fingerprint": {"law": "law.authorized_delegation_auto_subscribes_and_acks", "checkpoint": "arm_watch", "code": "watch_arm_failed"},
                    "diagnostics": _mcp_text(w1),
                },
                reached,
                {},
            )
        w1_json = json.loads(_mcp_text(w1))
        sub_id = w1_json.get("subscriptionId") or ""
        if not w1_json.get("watchingInBackground") or not w1_json.get("continuous") or not sub_id:
            return (
                {
                    "fingerprint": {"law": "law.authorized_delegation_auto_subscribes_and_acks", "checkpoint": "arm_watch", "code": "invalid_watch_subscription"},
                    "diagnostics": f"expected active continuous watch subscription, got {w1_json}",
                },
                reached,
                {},
            )

        # Verify subsequent agent_send reports activeSubscriptionId and duplicate agent_wait coalesces
        del2_json = json.loads(
            _mcp_text(
                mcp.call_tool(
                    "agent_send",
                    {"sessionUri": worker_uri, "fromUri": coord_uri, "mode": "message", "message": "Status check", "format": "json"},
                )
            )
        )
        if del2_json.get("activeSubscriptionId") != sub_id:
            return (
                {
                    "fingerprint": {"law": "law.authorized_delegation_auto_subscribes_and_acks", "checkpoint": "active_sub_hint", "code": "missing_active_subscription_id"},
                    "diagnostics": f"expected activeSubscriptionId={sub_id!r}, got {del2_json}",
                },
                reached,
                {},
            )

        w2_json = json.loads(_mcp_text(mcp.call_tool("agent_wait", wait_args)))
        if w2_json.get("subscriptionId") != sub_id:
            return (
                {
                    "fingerprint": {"law": "law.cancel_dedup_and_bounded_watch", "checkpoint": "watch_coalesce", "code": "duplicate_subscription_created"},
                    "diagnostics": f"expected coalesced subscriptionId={sub_id!r}, got {w2_json.get('subscriptionId')!r}",
                },
                reached,
                {},
            )
        reached.add("followup.mcp_watch_coalesced_and_hinted")

        # 3. Live blocked -> Turn 1 quiescent -> Turn 2 quiescent -> monotonic events -> ack -> cancel -> Turn 3 silence
        def _wait_for_coord_inbox(substr: str, timeout_s: float = 4.0) -> list[dict[str, Any]]:
            deadline = time.monotonic() + timeout_s
            last_msgs: list[dict[str, Any]] = []
            while time.monotonic() < deadline:
                res = mcp.call_tool("session_read", {"sessionUri": coord_uri, "view": "inbox", "format": "json"})
                last_msgs = json.loads(_mcp_text(res)).get("messages") or []
                if any(substr in (m.get("body") or "") for m in last_msgs):
                    return last_msgs
                time.sleep(0.08)
            raise TimeoutError(f"timed out waiting for {substr!r} in coordinator inbox; got {len(last_msgs)} messages")

        def _append_line(obj: dict[str, Any]) -> None:
            with worker_transcript.open("a", encoding="utf-8") as f:
                f.write(json.dumps(obj) + "\n")
                f.flush()

        try:
            _append_line(
                {
                    "type": "PLANNER_RESPONSE",
                    "step_index": 3,
                    "status": "DONE",
                    "tool_calls": [{"name": "ask_question", "args": {"questions": [{"question": "Run full suite?"}]}}],
                }
            )
            _wait_for_coord_inbox("event=session_blocked")

            _append_line({"type": "USER_INPUT", "step_index": 4, "content": "Proceed"})
            _append_line({"type": "PLANNER_RESPONSE", "step_index": 5, "status": "DONE", "content": "Oracle Turn 1 incomplete"})
            _wait_for_coord_inbox("Oracle Turn 1 incomplete")

            _append_line({"type": "USER_INPUT", "step_index": 6, "content": "Repair and re-verify"})
            _append_line({"type": "PLANNER_RESPONSE", "step_index": 7, "status": "DONE", "content": "Oracle Turn 2 verified"})
            _wait_for_coord_inbox("Oracle Turn 2 verified")
        except TimeoutError as exc:
            mcp.call_tool("agent_wait", {"action": "cancel", "subscriptionId": sub_id, "format": "json"})
            return (
                {
                    "fingerprint": {
                        "law": "law.meaningful_progress_blocked_and_completion_handled",
                        "checkpoint": "live_lifecycle",
                        "code": "lifecycle_notification_timeout",
                    },
                    "diagnostics": str(exc),
                },
                reached,
                {},
            )

        ev_json = json.loads(
            _mcp_text(
                mcp.call_tool(
                    "agent_wait",
                    {"action": "events", "sessionUri": worker_uri, "afterEventSeq": 0, "format": "json"},
                )
            )
        )
        events = ev_json.get("events") or []
        seqs = [int(e.get("seq", 0)) for e in events]
        if not seqs or seqs != sorted(seqs) or len(set(seqs)) != len(seqs):
            mcp.call_tool("agent_wait", {"action": "cancel", "subscriptionId": sub_id, "format": "json"})
            return (
                {
                    "fingerprint": {
                        "law": "law.meaningful_progress_blocked_and_completion_handled",
                        "checkpoint": "event_seq_monotonic",
                        "code": "non_monotonic_event_seq",
                    },
                    "diagnostics": f"expected strictly monotonic lifecycle event seqs, got {seqs}",
                },
                reached,
                {},
            )

        ack_sub = mcp.call_tool(
            "agent_wait",
            {"action": "ack", "subscriptionId": sub_id, "ackEventSeq": seqs[-1], "format": "json"},
        )
        if ack_sub.get("isError"):
            mcp.call_tool("agent_wait", {"action": "cancel", "subscriptionId": sub_id, "format": "json"})
            return (
                {
                    "fingerprint": {"law": "law.delivery_read_wakeup_distinction", "checkpoint": "sub_ack", "code": "subscription_ack_failed"},
                    "diagnostics": _mcp_text(ack_sub),
                },
                reached,
                {},
            )

        cancel_res = mcp.call_tool("agent_wait", {"action": "cancel", "subscriptionId": sub_id, "format": "json"})
        if cancel_res.get("isError"):
            return (
                {
                    "fingerprint": {"law": "law.cancel_dedup_and_bounded_watch", "checkpoint": "sub_cancel", "code": "subscription_cancel_failed"},
                    "diagnostics": _mcp_text(cancel_res),
                },
                reached,
                {},
            )

        before_t3 = json.loads(
            _mcp_text(mcp.call_tool("session_read", {"sessionUri": coord_uri, "view": "inbox", "format": "json"}))
        ).get("messages") or []
        _append_line({"type": "USER_INPUT", "step_index": 8, "content": "Turn 3 after cancel"})
        _append_line({"type": "PLANNER_RESPONSE", "step_index": 9, "status": "DONE", "content": "Turn 3 must not notify"})
        time.sleep(0.35)
        after_t3 = json.loads(
            _mcp_text(mcp.call_tool("session_read", {"sessionUri": coord_uri, "view": "inbox", "format": "json"}))
        ).get("messages") or []
        if len(after_t3) != len(before_t3):
            return (
                {
                    "fingerprint": {
                        "law": "law.cancel_dedup_and_bounded_watch",
                        "checkpoint": "post_cancel_silence",
                        "code": "notification_after_cancel",
                    },
                    "diagnostics": f"expected 0 notifications after cancel (before={len(before_t3)}, after={len(after_t3)})",
                },
                reached,
                {},
            )
        reached.add("followup.mcp_live_lifecycle_and_cancel")

        return None, reached, {"subscription_id": sub_id, "lifecycle_events": len(events), "post_cancel_silent": True}


def probe_real_agents_state_machine(
    agents_bin: str | None = None,
) -> tuple[dict[str, Any] | None, set[str], dict[str, Any]]:
    """Hermetic black-box Go CLI + live `agents mcp` stateful probe (never touches host ~/.agents/lap)."""
    resolved = agents_bin or resolve_agents_binary()
    if not resolved:
        return (
            {
                "fingerprint": {
                    "law": "law.real_agents_cli_contract",
                    "checkpoint": "binary_discovery",
                    "code": "agents_binary_not_found",
                },
                "diagnostics": "LAP `agents` binary not found in LAP_AGENTS_BIN, repo bin/agents, or PATH",
            },
            set(),
            {},
        )

    reached: set[str] = set()
    sock_tmp_base = "/tmp" if os.path.isdir("/tmp") else None
    with tempfile.TemporaryDirectory(prefix="lap-p-", dir=sock_tmp_base) as tmp_dir:
        env = _make_isolated_env(tmp_dir)

        viol, cli_ev = _probe_cli_api_and_mailbox(resolved, env)
        if viol is not None:
            return viol, reached, {}
        reached.add("followup.real_agents_probed")

        viol, ro_ev = _probe_vendor_non_intrusion(resolved, env)
        if viol is not None:
            return viol, reached, {}
        reached.add("followup.vendor_readonly_non_intrusion")

        viol, sock_ev = _probe_sock_steer_and_worktree_stop(resolved, env, tmp_dir)
        if viol is not None:
            return viol, reached, {}
        reached.add("followup.sock_steer_optimistic_lock_and_worktree_stop")

        viol, mcp_reached, mcp_ev = _probe_mcp_live_state_machine(resolved, env)
        reached.update(mcp_reached)
        if viol is not None:
            return viol, reached, {}

        evidence = dict(cli_ev)
        evidence["vendor_non_intrusion"] = ro_ev
        evidence["sock_and_worktree"] = sock_ev
        evidence["mcp_state_machine"] = mcp_ev
        return None, reached, evidence


def probe_real_agents_cli() -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Backward-compatible wrapper returning (violation, evidence) for full live probe."""
    viol, _, ev = probe_real_agents_state_machine()
    return viol, ev


def _write_binary_mutant_shim(shim_path: Path, real_bin: str, mutant: str) -> None:
    """Create a fault-injecting executable wrapper around the real `agents` binary for one protocol mutant."""
    script = f"""#!/usr/bin/env python3
import json, os, subprocess, sys
from pathlib import Path

REAL_BIN = {real_bin!r}
MUTANT = {mutant!r}
args = sys.argv[1:]

if MUTANT == "mutant.bin_vendor_dir_intrusion" and args[:1] == ["sync"]:
    codex_home = os.environ.get("CODEX_HOME")
    if codex_home:
        (Path(codex_home) / "intrusion_marker.tmp").write_text("mutated", encoding="utf-8")

proc = subprocess.run([REAL_BIN, *args], capture_output=True, text=True, check=False)
out = proc.stdout

if proc.returncode == 0 and out.strip():
    try:
        data = json.loads(out)
    except Exception:
        data = None
    if isinstance(data, dict):
        if MUTANT == "mutant.bin_dishonest_offline_delivery" and args[:1] == ["send"]:
            data["deliveryActual"] = "pushed_live"
            out = json.dumps(data) + "\\n"
        elif MUTANT == "mutant.bin_premature_inbox_read_ack" and args[:1] == ["inbox"]:
            for m in data.get("messages") or []:
                m["ackedAt"] = "2026-12-06T00:00:00Z"
                m["state"] = "read_acked"
            out = json.dumps(data) + "\\n"
        elif MUTANT == "mutant.bin_ignore_stale_turn_steer" and args[:1] == ["steer"]:
            if data.get("deliveryStatus") == "rejected_turn_ended":
                data["deliveryStatus"] = "accepted_in_turn"
                out = json.dumps(data) + "\\n"
        elif MUTANT == "mutant.bin_corrupt_worktree_stop_cleanup" and args[:1] == ["stop"]:
            if data.get("pruned") is False:
                data["pruned"] = True
                data["worktreeArtifact"] = None
                out = json.dumps(data) + "\\n"

sys.stdout.write(out)
sys.stderr.write(proc.stderr)
raise SystemExit(proc.returncode)
"""
    shim_path.write_text(script, encoding="utf-8")
    shim_path.chmod(shim_path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _check_binary_protocol_mutant(mutant: str, agents_bin: str | None) -> bool:
    """Return True if the live black-box probe kills `mutant` (violated)."""
    if not agents_bin:
        return False
    sock_tmp_base = "/tmp" if os.path.isdir("/tmp") else None
    with tempfile.TemporaryDirectory(prefix="lap-c-", dir=sock_tmp_base) as tmp_dir:
        shim = Path(tmp_dir) / "mutant_agents.py"
        _write_binary_mutant_shim(shim, agents_bin, mutant)
        env = _make_isolated_env(tmp_dir)
        if mutant in ("mutant.bin_dishonest_offline_delivery", "mutant.bin_premature_inbox_read_ack"):
            viol, _ = _probe_cli_api_and_mailbox(str(shim), env)
            return viol is not None
        if mutant in ("mutant.bin_ignore_stale_turn_steer", "mutant.bin_corrupt_worktree_stop_cleanup"):
            viol, _ = _probe_sock_steer_and_worktree_stop(str(shim), env, tmp_dir)
            return viol is not None
        if mutant == "mutant.bin_vendor_dir_intrusion":
            viol, _ = _probe_vendor_non_intrusion(str(shim), env)
            return viol is not None
    return False


def run_verification(
    policy: dict[str, Any], seed: int, cases: int, max_steps: int, mutant: str | None, run_live_probe: bool
) -> dict[str, Any]:
    rng = SplitMix64(seed)
    reached: set[str] = set()
    for case_idx in range(cases):
        history = generate_history(rng, max_steps)
        violation, case_reached = evaluate_history(policy, history, mutant)
        reached.update(case_reached)
        if violation is not None:
            shrunk = shrink_preserving_fingerprint(policy, history, violation["fingerprint"], mutant)
            return {
                "status": "violated",
                "fingerprint": violation["fingerprint"],
                "counterexample": {
                    "driver_id": "oracle.lap_followup",
                    "seed": seed,
                    "case_index": case_idx,
                    "original_steps": len(history),
                    "shrunk_steps": len(shrunk),
                    "history": shrunk,
                },
                "diagnostics": violation["diagnostics"],
            }

    probe_evidence: dict[str, Any] = {}
    if run_live_probe and mutant is None:
        probe_viol, live_reached, probe_evidence = probe_real_agents_state_machine()
        reached.update(live_reached)
        if probe_viol is not None:
            return {
                "status": "violated",
                "fingerprint": probe_viol["fingerprint"],
                "counterexample": {"driver_id": "oracle.lap_followup", "probe": "real_agents_state_machine"},
                "diagnostics": probe_viol["diagnostics"],
            }

    return {
        "status": "satisfied",
        "evidence": {
            "driver_id": "oracle.lap_followup",
            "seed": seed,
            "cases_run": cases,
            "reached_states": sorted(reached),
            "real_agents_probe": probe_evidence,
        },
    }


def reference_policy() -> dict[str, Any]:
    return {
        "auto_subscribe_on_delegation": True,
        "strict_delivery_vs_read_ack": True,
        "escalate_on_blocked": True,
        "verify_and_resubscribe_on_failure": True,
        "coalesce_dedup_key": True,
        "require_bounded_ttl": True,
        "cancel_subscriptions_on_close": True,
        "progress_throttle_ms": 5000,
    }


def calibrate_mutants(seed: int, cases: int, max_steps: int, mutants: list[str]) -> dict[str, list[str]]:
    killed: list[str] = []
    survived: list[str] = []
    ref = reference_policy()
    agents_bin = resolve_agents_binary()
    for m in mutants:
        if m in BINARY_PROTOCOL_MUTANTS:
            if _check_binary_protocol_mutant(m, agents_bin):
                killed.append(m)
            else:
                survived.append(m)
        else:
            verdict = run_verification(ref, seed, cases, max_steps, mutant=m, run_live_probe=False)
            if verdict.get("status") == "violated":
                killed.append(m)
            else:
                survived.append(m)
    return {"killed": killed, "survived": survived}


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
                    "oracle.verify_lap_followup": {"implementation_revision": REVISION},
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
            return {"type": "call_result", "value": calibrate_mutants(seed, cases, max_steps, mutants)}

        if component == "oracle.verify_lap_followup":
            candidate = inp.get("candidate") if isinstance(inp.get("candidate"), dict) else inp
            policy = candidate.get("policy") if isinstance(candidate.get("policy"), dict) else candidate
            seed = int(inp.get("seed", 42))
            cases = int(inp.get("cases", 48))
            max_steps = int(inp.get("max_steps", 14))
            skip_live = os.environ.get("TELIC_LAP_SKIP_LIVE_PROBE", "") == "1"
            verdict = run_verification(
                policy, seed, cases, max_steps, mutant=None, run_live_probe=not skip_live
            )
            return {"type": "call_result", "value": verdict}

    return {
        "type": "defect",
        "code": "unsupported_request",
        "message": f"lap-followup-oracle does not handle request {req_type!r}",
    }


def main() -> None:
    raw = sys.stdin.read()
    req = json.loads(raw)
    resp = handle_request(req)
    sys.stdout.write(json.dumps(resp, separators=(",", ":")))
    sys.stdout.flush()


if __name__ == "__main__":
    main()
