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
import platform
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

# Latest goose schema version across SQL migrations and Go migrations (CurrentReaderSchemaVersion).
def _detect_latest_schema_version() -> int:
    root = Path(__file__).resolve().parents[2]
    versions = [
        int(p.name.split("_", 1)[0])
        for p in (root / "spec" / "v0.1" / "migrations").glob("[0-9]*_*.sql")
    ]
    open_compat = root / "core-go" / "internal" / "store" / "open_compat.go"
    if open_compat.exists():
        m = re.search(r"CurrentReaderSchemaVersion\s+int64\s*=\s*(\d+)", open_compat.read_text(encoding="utf-8"))
        if m:
            versions.append(int(m.group(1)))
    return max(versions)


LATEST_SCHEMA_VERSION = _detect_latest_schema_version()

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
    "mutant.bin_drop_legacy_subscription_ack_on_upgrade",
    "mutant.bin_drop_multidriver_discovery",
    "mutant.bin_duplicate_incremental_index_or_budget_breach",
    "mutant.bin_skip_skill_refresh_or_checksum_gate",
    "mutant.bin_cli_mcp_surface_divergence",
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

        if wakeup_cap in ("live_socket_push", "claude_peer_push", "codex_queue_resume", "claude_hook_next_turn"):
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
            if wakeup_cap in ("live_socket_push", "claude_peer_push", "codex_queue_resume", "claude_hook_next_turn")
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
    wakeup_caps = ["live_socket_push", "claude_peer_push", "codex_queue_resume", "claude_hook_next_turn", "none"]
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


REPO_ROOT = Path(__file__).resolve().parents[2]


def _read_goose_up_sql(migration_filename: str) -> str:
    raw = (REPO_ROOT / "spec" / "v0.1" / "migrations" / migration_filename).read_text(encoding="utf-8")
    up_only = raw.split("-- +goose Down", 1)[0]
    cleaned = [
        ln
        for ln in up_only.splitlines()
        if not ln.strip().startswith("-- +goose")
    ]
    return "\n".join(cleaned)


def _init_goose_version_table(conn: sqlite3.Connection, versions: list[int]) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS goose_db_version (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            version_id INTEGER NOT NULL,
            is_applied INTEGER NOT NULL,
            tstamp TIMESTAMP DEFAULT (datetime('now'))
        )
        """
    )
    for v in versions:
        conn.execute("INSERT INTO goose_db_version (version_id, is_applied) VALUES (?, 1)", (v,))


def _probe_historical_db_upgrades(
    agents_bin: str, tmp_dir: str
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Verify concurrent multi-process upgrades from real v1 and v2 schemas preserve state & ACKs."""
    now_ms = int(time.time() * 1000)
    sql_v1 = _read_goose_up_sql("0001_init.sql")
    sql_v2 = _read_goose_up_sql("0002_lifecycle_subscriptions.sql")

    def _run_concurrent_upgrade(db_env: dict[str, str], commands: list[list[str]]) -> list[subprocess.CompletedProcess[str]]:
        procs = [
            subprocess.Popen(
                [agents_bin, *cmd],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=db_env,
            )
            for cmd in commands
        ]
        results: list[subprocess.CompletedProcess[str]] = []
        for idx, p in enumerate(procs):
            out, err = p.communicate(timeout=25)
            results.append(subprocess.CompletedProcess([agents_bin, *commands[idx]], p.returncode, out, err))
        return results

    # 1. Legacy v1 -> v3 upgrade (preserving sessions + acked/unacked messages + tasks)
    v1_dir = Path(tmp_dir) / "hist-v1"
    v1_dir.mkdir(parents=True, exist_ok=True)
    v1_env = _make_isolated_env(str(v1_dir))
    v1_db = Path(v1_env["LAP_HOME"]) / "state.db"
    conn = sqlite3.connect(v1_db)
    try:
        conn.executescript(sql_v1)
        _init_goose_version_table(conn, [0, 1])
        conn.execute(
            """
            INSERT INTO sessions (session_uri, driver, path, ownership, cwd, status, capabilities_json, updated_at)
            VALUES ('lap://codex/legacy-v1-sess', 'codex', '', 'observed', '/tmp', 'idle', '{}', ?)
            """,
            (now_ms,),
        )
        conn.execute(
            """
            INSERT INTO messages (id, thread_id, reply_to, from_uri, to_uri, channel, body, artifacts_json, delivered_at, acked_at, created_at)
            VALUES
              ('msg-v1-acked', '', '', 'lap://codex/a', 'lap://codex/legacy-v1-sess', 'direct', 'v1 acked body', '', ?, ?, ?),
              ('msg-v1-unread', '', '', 'lap://codex/a', 'lap://codex/legacy-v1-sess', 'direct', 'v1 unread body', '', NULL, NULL, ?)
            """,
            (now_ms, now_ms, now_ms - 10, now_ms),
        )
        conn.commit()
    finally:
        conn.close()

    v1_cmds = [
        ["ls", "--all", "--json"],
        ["inbox", "lap://codex/legacy-v1-sess", "--json"],
        ["wait", "--list", "--json"],
        ["ls", "--all", "--json"],
        ["wait", "--list", "--json"],
        ["inbox", "lap://codex/legacy-v1-sess", "--json"],
    ]
    for r in _run_concurrent_upgrade(v1_env, v1_cmds):
        if r.returncode != 0:
            return (
                {
                    "fingerprint": {
                        "law": "law.historical_db_upgrade_preservation",
                        "checkpoint": "v1_concurrent_upgrade",
                        "code": "v1_upgrade_failed",
                    },
                    "diagnostics": f"concurrent v1->v3 command failed (rc={r.returncode}): {r.stderr.strip() or r.stdout.strip()}",
                },
                {},
            )

    conn = sqlite3.connect(v1_db)
    try:
        v1_ver = conn.execute("SELECT MAX(version_id) FROM goose_db_version").fetchone()[0]
        v1_sess = conn.execute("SELECT COUNT(*) FROM sessions WHERE session_uri='lap://codex/legacy-v1-sess'").fetchone()[0]
        v1_acked = conn.execute("SELECT acked_at FROM messages WHERE id='msg-v1-acked'").fetchone()[0]
        v1_unread = conn.execute("SELECT acked_at, steered_turn_id, codex_queued FROM messages WHERE id='msg-v1-unread'").fetchone()
    finally:
        conn.close()
    if v1_ver != LATEST_SCHEMA_VERSION or v1_sess != 1 or v1_acked is None or v1_unread != (None, "", 0):
        return (
            {
                "fingerprint": {
                    "law": "law.historical_db_upgrade_preservation",
                    "checkpoint": "v1_state_preservation",
                    "code": "v1_state_lost",
                },
                "diagnostics": f"v1->v{LATEST_SCHEMA_VERSION} state check failed: ver={v1_ver} sess={v1_sess} acked={v1_acked} unread={v1_unread}",
            },
            {},
        )

    # 2. Legacy v2 -> v3 upgrade (preserving active watch_subscriptions + acked_event_seq + delivery_state)
    v2_dir = Path(tmp_dir) / "hist-v2"
    v2_dir.mkdir(parents=True, exist_ok=True)
    v2_env = _make_isolated_env(str(v2_dir))
    v2_db = Path(v2_env["LAP_HOME"]) / "state.db"
    conn = sqlite3.connect(v2_db)
    try:
        conn.executescript(sql_v1)
        conn.executescript(sql_v2)
        _init_goose_version_table(conn, [0, 1, 2])
        conn.execute(
            """
            INSERT INTO sessions (session_uri, driver, path, ownership, cwd, status, capabilities_json, updated_at)
            VALUES ('lap://antigravity/legacy-v2-target', 'antigravity', '', 'observed', '/tmp', 'stopped', '{}', ?)
            """,
            (now_ms,),
        )
        conn.execute(
            """
            INSERT INTO watch_subscriptions (
                id, dedup_key, target_uri, subscriber_uri, turn_scope, wait_until,
                baseline_turn_seq, baseline_event_seq, once, status, watcher_pid,
                lease_until_ms, expires_at_ms, last_event_seq, acked_event_seq,
                delivery_channel, delivery_state, wakeup_triggered, created_at, updated_at
            ) VALUES (
                'sub-legacy-v2-keep', 'legacy-v2-key', 'lap://antigravity/legacy-v2-target',
                'lap://codex/legacy-subscriber', 'current', 'quiescent',
                5, 10, 0, 'active', ?, ?, ?, 42, 42,
                'codex_queue_resume', 'read_acked', 1, ?, ?
            )
            """,
            (os.getpid(), now_ms + 3_600_000, now_ms + 3_600_000, now_ms - 1000, now_ms),
        )
        conn.commit()
    finally:
        conn.close()

    v2_cmds = [
        ["wait", "--list", "--json"],
        ["ls", "--all", "--json"],
        ["wait", "--list", "--json"],
        ["ls", "--all", "--json"],
        ["wait", "--list", "--json"],
        ["ls", "--all", "--json"],
    ]
    for r in _run_concurrent_upgrade(v2_env, v2_cmds):
        if r.returncode != 0:
            return (
                {
                    "fingerprint": {
                        "law": "law.historical_db_upgrade_preservation",
                        "checkpoint": "v2_concurrent_upgrade",
                        "code": "v2_upgrade_failed",
                    },
                    "diagnostics": f"concurrent v2->v3 command failed (rc={r.returncode}): {r.stderr.strip() or r.stdout.strip()}",
                },
                {},
            )

    conn = sqlite3.connect(v2_db)
    try:
        v2_ver = conn.execute("SELECT MAX(version_id) FROM goose_db_version").fetchone()[0]
        row = conn.execute(
            """
            SELECT status, acked_event_seq, delivery_state, include_progress, progress_interval_ms, stall_timeout_ms, event_filter, task_outcome
            FROM watch_subscriptions WHERE id='sub-legacy-v2-keep'
            """
        ).fetchone()
    finally:
        conn.close()
    if (
        v2_ver != LATEST_SCHEMA_VERSION
        or row is None
        or row[0] != "active"
        or row[1] != 42
        or row[2] != "read_acked"
        or row[3] != 1
        or row[4] != 60000
        or row[5] != 180000
        or row[6] != ""
        or row[7] != ""
    ):
        return (
            {
                "fingerprint": {
                    "law": "law.historical_db_upgrade_preservation",
                    "checkpoint": "v2_subscription_preservation",
                    "code": "v2_subscription_ack_lost",
                },
                "diagnostics": f"v2->v{LATEST_SCHEMA_VERSION} subscription preservation failed: ver={v2_ver} row={row}",
            },
            {},
        )

    return None, {"v1_upgraded_to": v1_ver, "v2_upgraded_to": v2_ver, "legacy_acked_seq": 42}


def _seed_multidriver_fixtures(env: dict[str, str]) -> dict[str, str]:
    """Seed realistic read-only fixtures for all 5 LAP driver families and return driver->unique_token."""
    now_ms = int(time.time() * 1000)
    tokens = {
        "codex": "codex_p2_compat_token",
        "claude-code": "claude_p2_compat_token",
        "claude-cowork": "cowork_p2_compat_token",
        "antigravity": "ag_p2_compat_token",
        "opencode": "opencode_p2_compat_token",
        "gemini-cli": "gemini_p2_compat_token",
    }

    # 1. Codex: state_5.sqlite + rollout JSONL
    codex_home = Path(env["CODEX_HOME"])
    codex_sess_dir = codex_home / "sessions" / "2026" / "12" / "06"
    codex_sess_dir.mkdir(parents=True, exist_ok=True)
    codex_rollout = codex_sess_dir / "rollout-2026-12-06T12-00-00-thr_p2_codex.jsonl"
    codex_rollout.write_text(
        "\n".join(
            [
                json.dumps({"type": "session_meta", "payload": {"id": "thr_p2_codex", "cwd": "/tmp/p2-codex"}}),
                json.dumps({"type": "event_msg", "payload": {"type": "task_started", "turn_id": "ct-1"}}),
                json.dumps({"type": "event_msg", "payload": {"type": "user_message", "message": "Verify codex compat"}}),
                json.dumps(
                    {
                        "type": "response_item",
                        "payload": {
                            "type": "message",
                            "role": "assistant",
                            "content": f"Codex reply with {tokens['codex']}",
                        },
                    }
                ),
                json.dumps(
                    {
                        "type": "event_msg",
                        "payload": {
                            "type": "task_complete",
                            "turn_id": "ct-1",
                            "last_agent_message": f"Codex reply with {tokens['codex']}",
                        },
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    codex_db = codex_home / "state_5.sqlite"
    conn = sqlite3.connect(codex_db)
    try:
        conn.execute(
            """
            CREATE TABLE threads (
                id TEXT PRIMARY KEY,
                rollout_path TEXT,
                title TEXT,
                cwd TEXT,
                updated_at INTEGER,
                archived INTEGER DEFAULT 0
            )
            """
        )
        conn.execute(
            "INSERT INTO threads (id, rollout_path, title, cwd, updated_at, archived) VALUES (?, ?, ?, ?, ?, 0)",
            ("thr_p2_codex", str(codex_rollout), "Codex P2 Compat", "/tmp/p2-codex", now_ms),
        )
        conn.commit()
    finally:
        conn.close()

    # 2. Claude Code + Claude Cowork JSONL
    claude_proj = Path(env["LAP_CLAUDE_HOME"]) / "projects" / "-tmp-p2-claude"
    claude_proj.mkdir(parents=True, exist_ok=True)
    (claude_proj / "ses_p2_claude.jsonl").write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "type": "user",
                        "sessionId": "ses_p2_claude",
                        "cwd": "/tmp/p2-claude",
                        "message": {"role": "user", "content": "Check claude compat"},
                    }
                ),
                json.dumps(
                    {
                        "type": "assistant",
                        "sessionId": "ses_p2_claude",
                        "cwd": "/tmp/p2-claude",
                        "message": {
                            "role": "assistant",
                            "stop_reason": "end_turn",
                            "content": [{"type": "text", "text": f"Claude reply with {tokens['claude-code']}"}],
                        },
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    cowork_dir = Path(env["LAP_CLAUDE_APPSUPPORT"]) / "local-agent-mode-sessions" / "org1" / "ws1"
    cowork_dir.mkdir(parents=True, exist_ok=True)
    (cowork_dir / "local_p2_cowork.jsonl").write_text(
        json.dumps(
            {
                "type": "assistant",
                "sessionId": "local_p2_cowork",
                "cwd": "/tmp/p2-cowork",
                "message": {"role": "assistant", "stop_reason": "end_turn", "content": f"Cowork {tokens['claude-cowork']}"},
            }
        )
        + "\n",
        encoding="utf-8",
    )

    # 3. Antigravity App (parent + subagent)
    ag_root = Path(env["LAP_GEMINI_HOME"]) / "antigravity"
    parent_logs = ag_root / "brain" / "ag_p2_parent" / ".system_generated" / "logs"
    child_logs = ag_root / "brain" / "ag_p2_child" / ".system_generated" / "logs"
    parent_logs.mkdir(parents=True, exist_ok=True)
    child_logs.mkdir(parents=True, exist_ok=True)
    (parent_logs / "transcript.jsonl").write_text(
        json.dumps({"type": "USER_INPUT", "step_index": 1, "created_at": now_ms - 200, "content": "Parent task"})
        + "\n"
        + json.dumps({"type": "PLANNER_RESPONSE", "step_index": 2, "status": "DONE", "created_at": now_ms - 100, "content": f"AG parent {tokens['antigravity']}"})
        + "\n",
        encoding="utf-8",
    )
    (child_logs / "transcript.jsonl").write_text(
        json.dumps({"type": "PLANNER_RESPONSE", "step_index": 1, "status": "DONE", "created_at": now_ms - 50, "content": "AG child done"})
        + "\n",
        encoding="utf-8",
    )
    conn = sqlite3.connect(ag_root / "conversation_summaries.db")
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
            ('ag_p2_parent', 'AG P2 Parent', 'Parent done', ?, '["file:///tmp/p2-ag"]', 'CASCADE_RUN_STATUS_IDLE', 'app', 'proj-p2', 'antigravity', '', 0, 0),
            ('ag_p2_child', 'AG P2 Child', 'Child done', ?, '["file:///tmp/p2-ag"]', 'CASCADE_RUN_STATUS_IDLE', 'app', 'proj-p2', 'antigravity', 'ag_p2_parent', 0, 0)
            """,
            (now_ms, now_ms),
        )
        conn.commit()
    finally:
        conn.close()

    # 4. OpenCode: opencode.db (session_v2 + session_message) + storage/session/*.json
    oc_dir = Path(env["LAP_OPENCODE_DATA_DIR"])
    oc_db = oc_dir / "opencode.db"
    conn = sqlite3.connect(oc_db)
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
                time_archived INTEGER DEFAULT 0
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
            "INSERT INTO session_v2 VALUES ('oc_p2_sql', '', '/tmp/p2-opencode', 'OpenCode P2', 'gpt-5', ?, ?, 0)",
            (now_ms, now_ms - 500),
        )
        conn.execute(
            "INSERT INTO session_message VALUES ('m1', 'oc_p2_sql', 'assistant', 1, ?, ?)",
            (now_ms, json.dumps({"role": "assistant", "text": f"OpenCode reply {tokens['opencode']}"})),
        )
        conn.commit()
    finally:
        conn.close()
    oc_json_dir = oc_dir / "storage" / "session"
    oc_json_dir.mkdir(parents=True, exist_ok=True)
    (oc_json_dir / "oc_p2_json.json").write_text(
        json.dumps({"id": "oc_p2_json", "directory": "/tmp/p2-opencode-json", "title": "OpenCode JSON", "time": {"updated": now_ms}}),
        encoding="utf-8",
    )

    # 5. Gemini CLI: tmp/<hash>/chats/*.json
    gem_chats = Path(env["LAP_GEMINI_HOME"]) / "tmp" / "projp2hash" / "chats"
    gem_chats.mkdir(parents=True, exist_ok=True)
    (gem_chats / "session-p2-gemini.json").write_text(
        json.dumps(
            {
                "sessionId": "gem_p2_01",
                "cwd": "/tmp/p2-gemini",
                "messages": [
                    {"role": "user", "content": "Check gemini cli"},
                    {"role": "model", "content": f"Gemini reply with {tokens['gemini-cli']}"},
                ],
            }
        ),
        encoding="utf-8",
    )
    return tokens


def _probe_multi_driver_compatibility(
    agents_bin: str, tmp_dir: str
) -> tuple[dict[str, Any] | None, dict[str, Any], dict[str, str]]:
    """Verify all 5 driver formats index cleanly, preserve read-only vendor homes, and are FTS5 searchable."""
    md_dir = Path(tmp_dir) / "multidriver"
    md_dir.mkdir(parents=True, exist_ok=True)
    md_env = _make_isolated_env(str(md_dir))
    tokens = _seed_multidriver_fixtures(md_env)

    vendor_roots = [
        Path(md_env["CODEX_HOME"]),
        Path(md_env["LAP_CLAUDE_HOME"]),
        Path(md_env["LAP_CLAUDE_APPSUPPORT"]),
        Path(md_env["LAP_GEMINI_HOME"]),
        Path(md_env["LAP_OPENCODE_DATA_DIR"]),
    ]
    before_snaps = [_snapshot_tree(r) for r in vendor_roots]

    sync_proc = subprocess.run(
        [agents_bin, "sync", "--full", "--json"],
        capture_output=True,
        text=True,
        env=md_env,
        timeout=25,
        check=False,
    )
    if sync_proc.returncode != 0:
        return (
            {
                "fingerprint": {"law": "law.multi_driver_format_compatibility", "checkpoint": "sync", "code": "multidriver_sync_failed"},
                "diagnostics": sync_proc.stderr.strip() or sync_proc.stdout.strip(),
            },
            {},
            md_env,
        )

    after_snaps = [_snapshot_tree(r) for r in vendor_roots]
    if before_snaps != after_snaps:
        return (
            {
                "fingerprint": {"law": "law.multi_driver_format_compatibility", "checkpoint": "readonly", "code": "vendor_mutated_during_multidriver_sync"},
                "diagnostics": "one or more vendor fixture directories were modified during multi-driver sync",
            },
            {},
            md_env,
        )

    ls_proc = subprocess.run(
        [agents_bin, "ls", "--all", "--include-subagents", "--json"],
        capture_output=True,
        text=True,
        env=md_env,
        timeout=15,
        check=False,
    )
    if ls_proc.returncode != 0:
        return (
            {
                "fingerprint": {"law": "law.multi_driver_format_compatibility", "checkpoint": "ls", "code": "multidriver_ls_failed"},
                "diagnostics": ls_proc.stderr.strip() or ls_proc.stdout.strip(),
            },
            {},
            md_env,
        )
    sessions = json.loads(ls_proc.stdout).get("sessions") or []
    found_drivers = {s.get("driver") for s in sessions}
    required_drivers = {"codex", "claude-code", "antigravity", "opencode", "gemini-cli"}
    missing_drivers = sorted(required_drivers - found_drivers)
    if missing_drivers:
        return (
            {
                "fingerprint": {"law": "law.multi_driver_format_compatibility", "checkpoint": "discovery", "code": "missing_driver_sessions"},
                "diagnostics": f"missing expected drivers {missing_drivers}; discovered {sorted(found_drivers)}",
            },
            {},
            md_env,
        )

    subagent_hits = [s for s in sessions if s.get("sessionUri") == "lap://antigravity/ag_p2_child" and s.get("isSubagent")]
    if not subagent_hits:
        return (
            {
                "fingerprint": {"law": "law.multi_driver_format_compatibility", "checkpoint": "subagent_linkage", "code": "missing_antigravity_subagent"},
                "diagnostics": f"expected ag_p2_child with isSubagent=true in ls output: {sessions}",
            },
            {},
            md_env,
        )

    for drv, tok in tokens.items():
        if drv == "claude-cowork":
            continue
        s_proc = subprocess.run(
            [agents_bin, "search", tok, "--json"],
            capture_output=True,
            text=True,
            env=md_env,
            timeout=15,
            check=False,
        )
        if s_proc.returncode != 0:
            return (
                {
                    "fingerprint": {"law": "law.multi_driver_format_compatibility", "checkpoint": "fts_search", "code": "driver_search_failed"},
                    "diagnostics": f"search for {drv} token {tok} failed: {s_proc.stderr.strip()}",
                },
                {},
                md_env,
            )
        hits = json.loads(s_proc.stdout).get("hits") or []
        if not hits:
            return (
                {
                    "fingerprint": {"law": "law.multi_driver_format_compatibility", "checkpoint": "fts_search", "code": "driver_token_not_indexed"},
                    "diagnostics": f"FTS5 search returned 0 hits for {drv} token {tok!r}",
                },
                {},
                md_env,
            )

    return None, {"drivers_verified": sorted(required_drivers), "sessions_discovered": len(sessions)}, md_env


def _probe_indexing_correctness_and_perf_budget(
    agents_bin: str, tmp_dir: str
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Verify bounded/incremental indexing idempotency and warm-sync (<2000ms) / search (<1500ms) budgets."""
    perf_dir = Path(tmp_dir) / "perf-budget"
    perf_dir.mkdir(parents=True, exist_ok=True)
    perf_env = _make_isolated_env(str(perf_dir))

    # Seed 120 realistic Claude JSONL session files across 4 project dirs
    claude_projects = Path(perf_env["LAP_CLAUDE_HOME"]) / "projects"
    target_jsonl: Path | None = None
    for i in range(120):
        pdir = claude_projects / f"-tmp-perf-proj-{i % 4}"
        pdir.mkdir(parents=True, exist_ok=True)
        sid = f"ses_perf_{i:03d}"
        fpath = pdir / f"{sid}.jsonl"
        fpath.write_text(
            json.dumps({"type": "user", "sessionId": sid, "cwd": f"/tmp/perf-{i % 4}", "message": {"role": "user", "content": f"Perf prompt {i}"}})
            + "\n"
            + json.dumps(
                {
                    "type": "assistant",
                    "sessionId": sid,
                    "cwd": f"/tmp/perf-{i % 4}",
                    "message": {"role": "assistant", "stop_reason": "end_turn", "content": f"Perf answer {i} perf_seed_token_{i:03d}"},
                }
            )
            + "\n",
            encoding="utf-8",
        )
        if i == 0:
            target_jsonl = fpath

    full_proc = subprocess.run(
        [agents_bin, "sync", "--full", "--json"],
        capture_output=True,
        text=True,
        env=perf_env,
        timeout=30,
        check=False,
    )
    if full_proc.returncode != 0:
        return (
            {
                "fingerprint": {"law": "law.indexing_correctness_and_perf_budget", "checkpoint": "full_sync", "code": "full_sync_failed"},
                "diagnostics": full_proc.stderr.strip() or full_proc.stdout.strip(),
            },
            {},
        )

    def _session_transcript_seqs(conn: sqlite3.Connection, session_uri: str) -> list[int]:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(transcript_events)").fetchall()}
        if "session_ref_id" in cols:
            rows = conn.execute(
                """
                SELECT te.seq
                FROM transcript_events te
                JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
                WHERE sr.session_uri = ?
                ORDER BY te.seq ASC
                """,
                (session_uri,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT seq FROM transcript_events WHERE session_uri = ? ORDER BY seq ASC",
                (session_uri,),
            ).fetchall()
        return [r[0] for r in rows]

    db_path = Path(perf_env["LAP_HOME"]) / "state.db"
    conn = sqlite3.connect(db_path)
    try:
        before_count = len(_session_transcript_seqs(conn, "lap://claude-code/ses_perf_000"))
    finally:
        conn.close()
    if before_count < 2:
        return (
            {
                "fingerprint": {"law": "law.indexing_correctness_and_perf_budget", "checkpoint": "full_sync", "code": "missing_indexed_events"},
                "diagnostics": f"expected >=2 transcript_events for ses_perf_000, got {before_count}",
            },
            {},
        )

    # Warm no-op sync: must index 0 new events and finish within 2000ms budget
    t0 = time.monotonic()
    warm_proc = subprocess.run(
        [agents_bin, "sync", "--json"],
        capture_output=True,
        text=True,
        env=perf_env,
        timeout=15,
        check=False,
    )
    warm_ms = int((time.monotonic() - t0) * 1000)
    if warm_proc.returncode != 0:
        return (
            {
                "fingerprint": {"law": "law.indexing_correctness_and_perf_budget", "checkpoint": "warm_sync", "code": "warm_sync_failed"},
                "diagnostics": warm_proc.stderr.strip() or warm_proc.stdout.strip(),
            },
            {},
        )
    warm_json = json.loads(warm_proc.stdout)
    warm_indexed = int(warm_json.get("eventsIndexed", 0))
    conn = sqlite3.connect(db_path)
    try:
        after_noop_count = len(_session_transcript_seqs(conn, "lap://claude-code/ses_perf_000"))
    finally:
        conn.close()
    if warm_indexed != 0 or after_noop_count != before_count:
        return (
            {
                "fingerprint": {"law": "law.indexing_correctness_and_perf_budget", "checkpoint": "warm_idempotency", "code": "duplicate_reindex_on_unchanged_source"},
                "diagnostics": f"warm no-op sync re-indexed events: eventsIndexed={warm_indexed}, count {before_count}->{after_noop_count}",
            },
            {},
        )
    if warm_ms > 2000:
        return (
            {
                "fingerprint": {"law": "law.indexing_correctness_and_perf_budget", "checkpoint": "warm_perf_budget", "code": "warm_sync_budget_exceeded"},
                "diagnostics": f"warm sync over 120 files took {warm_ms}ms (budget <= 2000ms)",
            },
            {},
        )

    # Incremental append: add 1 line -> warm sync appends exactly 1 row -> FTS5 search within 1500ms
    assert target_jsonl is not None
    with target_jsonl.open("a", encoding="utf-8") as f:
        f.write(
            json.dumps(
                {
                    "type": "assistant",
                    "sessionId": "ses_perf_000",
                    "cwd": "/tmp/perf-0",
                    "message": {"role": "assistant", "stop_reason": "end_turn", "content": "Delta incremental_delta_p2_token"},
                }
            )
            + "\n"
        )
    inc_proc = subprocess.run(
        [agents_bin, "sync", "--json"],
        capture_output=True,
        text=True,
        env=perf_env,
        timeout=15,
        check=False,
    )
    if inc_proc.returncode != 0:
        return (
            {
                "fingerprint": {"law": "law.indexing_correctness_and_perf_budget", "checkpoint": "incremental_sync", "code": "incremental_sync_failed"},
                "diagnostics": inc_proc.stderr.strip() or inc_proc.stdout.strip(),
            },
            {},
        )
    conn = sqlite3.connect(db_path)
    try:
        seqs = _session_transcript_seqs(conn, "lap://claude-code/ses_perf_000")
    finally:
        conn.close()
    if len(seqs) != before_count + 1 or seqs != sorted(seqs) or len(set(seqs)) != len(seqs):
        return (
            {
                "fingerprint": {"law": "law.indexing_correctness_and_perf_budget", "checkpoint": "incremental_delta", "code": "incremental_delta_count_mismatch"},
                "diagnostics": f"expected {before_count + 1} monotonic seqs after 1-line append, got {seqs}",
            },
            {},
        )

    t1 = time.monotonic()
    q_proc = subprocess.run(
        [agents_bin, "search", "incremental_delta_p2_token", "--json"],
        capture_output=True,
        text=True,
        env=perf_env,
        timeout=15,
        check=False,
    )
    search_ms = int((time.monotonic() - t1) * 1000)
    hits = json.loads(q_proc.stdout).get("hits") or [] if q_proc.returncode == 0 else []
    if q_proc.returncode != 0 or not any(h.get("sessionUri") == "lap://claude-code/ses_perf_000" for h in hits):
        return (
            {
                "fingerprint": {"law": "law.indexing_correctness_and_perf_budget", "checkpoint": "fts_search", "code": "incremental_token_not_searchable"},
                "diagnostics": f"FTS5 search missed incremental_delta_p2_token: rc={q_proc.returncode} hits={hits}",
            },
            {},
        )
    if search_ms > 1500:
        return (
            {
                "fingerprint": {"law": "law.indexing_correctness_and_perf_budget", "checkpoint": "search_perf_budget", "code": "search_budget_exceeded"},
                "diagnostics": f"FTS5 search took {search_ms}ms (budget <= 1500ms)",
            },
            {},
        )

    return None, {"seeded_sessions": 120, "warm_sync_ms": warm_ms, "fts_search_ms": search_ms, "delta_events": 1}


def _probe_release_asset_and_upgrade_contract(
    agents_bin: str, tmp_dir: str
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Verify .goreleaser.yaml matrix, hermetic install.sh upgrade + 3-way SKILL.md refresh, and tampered checksum rejection."""
    goreleaser_path = REPO_ROOT / ".goreleaser.yaml"
    install_sh = REPO_ROOT / "scripts" / "install.sh"
    canonical_skill = REPO_ROOT / "skills" / "agents" / "SKILL.md"
    for req_file in (goreleaser_path, install_sh, canonical_skill):
        if not req_file.is_file():
            return (
                {
                    "fingerprint": {"law": "law.release_asset_and_upgrade_contract", "checkpoint": "repo_files", "code": "missing_release_file"},
                    "diagnostics": f"missing required release file: {req_file}",
                },
                {},
            )

    gr_text = goreleaser_path.read_text(encoding="utf-8")
    for token in ("darwin", "linux", "windows", "amd64", "arm64", "checksums.txt", "scripts/install.sh", "skills/agents/SKILL.md"):
        if token not in gr_text:
            return (
                {
                    "fingerprint": {"law": "law.release_asset_and_upgrade_contract", "checkpoint": "goreleaser_contract", "code": "missing_goreleaser_target"},
                    "diagnostics": f".goreleaser.yaml missing expected release contract entry {token!r}",
                },
                {},
            )

    sys_name = platform.system().lower()
    mach = platform.machine().lower()
    goos = "darwin" if sys_name == "darwin" else "linux" if sys_name == "linux" else sys_name
    goarch = "arm64" if mach in ("arm64", "aarch64") else "amd64" if mach in ("x86_64", "amd64") else mach
    archive_name = f"agents_{goos}_{goarch}.tar.gz"

    rel_dir = Path(tmp_dir) / "release-upgrade"
    bundle_dir = rel_dir / "bundle"
    fake_home = rel_dir / "home"
    install_dir = fake_home / ".local" / "bin"
    bundle_dir.mkdir(parents=True, exist_ok=True)
    install_dir.mkdir(parents=True, exist_ok=True)

    # Package candidate agents binary + LICENSE + README + SKILL.md into GoReleaser-format tar.gz
    archive_path = bundle_dir / archive_name
    with tarfile.open(archive_path, "w:gz") as tf:
        tf.add(agents_bin, arcname="agents")
        tf.add(REPO_ROOT / "LICENSE", arcname="LICENSE")
        tf.add(REPO_ROOT / "README.md", arcname="README.md")
        tf.add(canonical_skill, arcname="skills/agents/SKILL.md")

    archive_sha = hashlib.sha256(archive_path.read_bytes()).hexdigest()
    (bundle_dir / "checksums.txt").write_text(f"{archive_sha}  {archive_name}\n", encoding="utf-8")

    # Seed pre-existing old binary + stale lap-stub: "1" skill files to test real in-place upgrade
    old_bin = install_dir / "agents"
    old_bin.write_text("#!/bin/sh\necho 'agents 0.1.0-old'\n", encoding="utf-8")
    old_bin.chmod(0o755)
    ag_skill = fake_home / ".agents" / "skills" / "agents" / "SKILL.md"
    cl_skill = fake_home / ".claude" / "skills" / "agents" / "SKILL.md"
    for sp in (ag_skill, cl_skill):
        sp.parent.mkdir(parents=True, exist_ok=True)
        sp.write_text("---\nname: agents\nlap-stub: \"1\"\n---\nold stub\n", encoding="utf-8")

    inst_env = _make_isolated_env(str(rel_dir / "iso"))
    inst_env["HOME"] = str(fake_home)
    inst_env["LAP_INSTALL_DIR"] = str(install_dir)
    inst_env["LAP_RELEASE_BASE_URL"] = f"file://{bundle_dir}"
    inst_env["LAP_VERSION"] = "v0.1.0-candidate"
    inst_env["LAP_NO_MODIFY_PATH"] = "1"
    inst_env["LAP_NO_PROGRESS"] = "1"
    inst_env.pop("GITHUB_TOKEN", None)
    inst_env.pop("GH_TOKEN", None)

    up_proc = subprocess.run(
        ["sh", str(install_sh)],
        capture_output=True,
        text=True,
        env=inst_env,
        timeout=30,
        check=False,
    )
    if up_proc.returncode != 0:
        return (
            {
                "fingerprint": {"law": "law.release_asset_and_upgrade_contract", "checkpoint": "install_sh_upgrade", "code": "install_script_failed"},
                "diagnostics": f"install.sh failed (rc={up_proc.returncode}): {up_proc.stderr.strip() or up_proc.stdout.strip()}",
            },
            {},
        )

    installed_sha = hashlib.sha256((install_dir / "agents").read_bytes()).hexdigest()
    expected_bin_sha = hashlib.sha256(Path(agents_bin).read_bytes()).hexdigest()
    if installed_sha != expected_bin_sha:
        return (
            {
                "fingerprint": {"law": "law.release_asset_and_upgrade_contract", "checkpoint": "binary_sha", "code": "installed_binary_mismatch"},
                "diagnostics": f"installed binary sha mismatch: {installed_sha} != {expected_bin_sha}",
            },
            {},
        )

    canon_skill_sha = hashlib.sha256(canonical_skill.read_bytes()).hexdigest()
    ag_skill_sha = hashlib.sha256(ag_skill.read_bytes()).hexdigest()
    cl_skill_sha = hashlib.sha256(cl_skill.read_bytes()).hexdigest()
    if ag_skill_sha != canon_skill_sha or cl_skill_sha != canon_skill_sha:
        return (
            {
                "fingerprint": {"law": "law.release_asset_and_upgrade_contract", "checkpoint": "skill_refresh", "code": "stale_skill_not_refreshed"},
                "diagnostics": f"install.sh did not refresh 3-way SKILL.md SHA-256: canon={canon_skill_sha[:12]} ag={ag_skill_sha[:12]} claude={cl_skill_sha[:12]}",
            },
            {},
        )

    # Negative check: tampered checksums.txt must fail closed without overwriting valid binary
    bad_bundle = rel_dir / "bad-bundle"
    bad_bundle.mkdir(parents=True, exist_ok=True)
    shutil.copy2(archive_path, bad_bundle / archive_name)
    (bad_bundle / "checksums.txt").write_text(f"{'0' * 64}  {archive_name}\n", encoding="utf-8")
    bad_env = dict(inst_env)
    bad_env["LAP_RELEASE_BASE_URL"] = f"file://{bad_bundle}"
    bad_proc = subprocess.run(
        ["sh", str(install_sh)],
        capture_output=True,
        text=True,
        env=bad_env,
        timeout=30,
        check=False,
    )
    if bad_proc.returncode == 0:
        return (
            {
                "fingerprint": {"law": "law.release_asset_and_upgrade_contract", "checkpoint": "checksum_fail_closed", "code": "tampered_checksum_accepted"},
                "diagnostics": "install.sh must fail closed when checksums.txt does not match archive SHA-256",
            },
            {},
        )
    if hashlib.sha256((install_dir / "agents").read_bytes()).hexdigest() != expected_bin_sha:
        return (
            {
                "fingerprint": {"law": "law.release_asset_and_upgrade_contract", "checkpoint": "checksum_fail_closed", "code": "binary_corrupted_on_bad_checksum"},
                "diagnostics": "failed install.sh run modified existing installed binary",
            },
            {},
        )

    return None, {
        "archive": archive_name,
        "installed_binary_verified": True,
        "skill_3way_sha256_matched": True,
        "tampered_checksum_rejected": True,
    }


def _node_ts_flags() -> list[str]:
    proc = subprocess.run(["node", "-e", "console.log(process.versions.node.split('.')[0])"], capture_output=True, text=True, check=False)
    if proc.returncode == 0:
        try:
            if int(proc.stdout.strip()) >= 23:
                return []
        except ValueError:
            pass
    return ["--experimental-strip-types"]


def _probe_cli_mcp_sdk_parity(
    agents_bin: str, md_env: dict[str, str]
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Verify CLI, MCP, Python SDK, and TypeScript SDK return consistent state over the same LAP_HOME."""
    cli_ls = subprocess.run(
        [agents_bin, "ls", "--all", "--include-subagents", "--json"],
        capture_output=True,
        text=True,
        env=md_env,
        timeout=15,
        check=False,
    )
    if cli_ls.returncode != 0:
        return (
            {
                "fingerprint": {"law": "law.cli_mcp_sdk_surface_parity", "checkpoint": "cli_ls", "code": "cli_ls_failed"},
                "diagnostics": cli_ls.stderr.strip() or cli_ls.stdout.strip(),
            },
            {},
        )
    cli_sessions = {
        s["sessionUri"]: (s.get("driver"), s.get("status"), s.get("ownership"), s.get("wakeupCapability"))
        for s in (json.loads(cli_ls.stdout).get("sessions") or [])
    }

    with MCPStdioClient(agents_bin, ["mcp"], md_env) as mcp:
        mcp_ls_res = mcp.call_tool("agents_list", {"includeAll": True, "includeSubagents": True, "format": "json"})
        if mcp_ls_res.get("isError"):
            return (
                {
                    "fingerprint": {"law": "law.cli_mcp_sdk_surface_parity", "checkpoint": "mcp_ls", "code": "mcp_ls_failed"},
                    "diagnostics": _mcp_text(mcp_ls_res),
                },
                {},
            )
        mcp_sessions = {
            s["sessionUri"]: (s.get("driver"), s.get("status"), s.get("ownership"), s.get("wakeupCapability"))
            for s in (json.loads(_mcp_text(mcp_ls_res)).get("sessions") or [])
        }
        if cli_sessions != mcp_sessions:
            return (
                {
                    "fingerprint": {"law": "law.cli_mcp_sdk_surface_parity", "checkpoint": "ls_parity", "code": "cli_mcp_sessions_diverged"},
                    "diagnostics": f"CLI vs MCP session list diverged: cli={cli_sessions} mcp={mcp_sessions}",
                },
                {},
            )

        query = "codex_p2_compat_token"
        cli_search = subprocess.run(
            [agents_bin, "search", query, "--json"],
            capture_output=True,
            text=True,
            env=md_env,
            timeout=15,
            check=False,
        )
        cli_hits = sorted({h.get("sessionUri", "") for h in (json.loads(cli_search.stdout).get("hits") or [])}) if cli_search.returncode == 0 else []
        mcp_search_res = mcp.call_tool("sessions_search", {"query": query, "format": "json"})
        mcp_hits = sorted({h.get("sessionUri", "") for h in (json.loads(_mcp_text(mcp_search_res)).get("hits") or [])})
        if not cli_hits or cli_hits != mcp_hits:
            return (
                {
                    "fingerprint": {"law": "law.cli_mcp_sdk_surface_parity", "checkpoint": "search_parity", "code": "cli_mcp_search_diverged"},
                    "diagnostics": f"CLI vs MCP search hits diverged for {query!r}: cli={cli_hits} mcp={mcp_hits}",
                },
                {},
            )

        target_uri = cli_hits[0]
        cli_ho = subprocess.run(
            [agents_bin, "handoff", target_uri, "--json"],
            capture_output=True,
            text=True,
            env=md_env,
            timeout=15,
            check=False,
        )
        mcp_ho_res = mcp.call_tool("session_read", {"sessionUri": target_uri, "view": "handoff", "format": "json"})
        if cli_ho.returncode != 0 or mcp_ho_res.get("isError"):
            return (
                {
                    "fingerprint": {"law": "law.cli_mcp_sdk_surface_parity", "checkpoint": "handoff_parity", "code": "handoff_call_failed"},
                    "diagnostics": f"handoff failed: cli_rc={cli_ho.returncode} mcp_err={mcp_ho_res.get('isError')}",
                },
                {},
            )
        cli_ho_json = json.loads(cli_ho.stdout)
        mcp_ho_json = json.loads(_mcp_text(mcp_ho_res))
        if cli_ho_json.get("sourceUri") != target_uri or mcp_ho_json.get("sourceUri") != target_uri:
            return (
                {
                    "fingerprint": {"law": "law.cli_mcp_sdk_surface_parity", "checkpoint": "handoff_parity", "code": "handoff_uri_mismatch"},
                    "diagnostics": f"handoff sourceUri mismatch: cli={cli_ho_json.get('sourceUri')} mcp={mcp_ho_json.get('sourceUri')}",
                },
                {},
            )

    # Python SDK parity over the same isolated LAP_HOME
    py_env = dict(md_env)
    py_env["LAP_AGENTS_BIN"] = agents_bin
    py_code = f"""
import asyncio, json, sys
sys.path.insert(0, {str(REPO_ROOT / "sdk" / "python")!r})
import lap_workflow
async def _m():
    hits = await lap_workflow.search_transcripts({query!r})
    ho = await lap_workflow.handoff({target_uri!r})
    print(json.dumps({{"hits": sorted({{h.get("sessionUri","") for h in hits}}), "handoffUri": ho.get("sourceUri")}}))
asyncio.run(_m())
"""
    py_proc = subprocess.run([sys.executable, "-c", py_code], capture_output=True, text=True, env=py_env, timeout=20, check=False)
    if py_proc.returncode != 0:
        return (
            {
                "fingerprint": {"law": "law.cli_mcp_sdk_surface_parity", "checkpoint": "python_sdk_parity", "code": "python_sdk_failed"},
                "diagnostics": py_proc.stderr.strip() or py_proc.stdout.strip(),
            },
            {},
        )
    py_res = json.loads(py_proc.stdout)
    if py_res.get("hits") != cli_hits or py_res.get("handoffUri") != target_uri:
        return (
            {
                "fingerprint": {"law": "law.cli_mcp_sdk_surface_parity", "checkpoint": "python_sdk_parity", "code": "python_sdk_diverged"},
                "diagnostics": f"Python SDK diverged from CLI/MCP: py={py_res} cli_hits={cli_hits}",
            },
            {},
        )

    ts_checked = False
    if shutil.which("node"):
        ts_flags = _node_ts_flags()
        ts_mod = (REPO_ROOT / "sdk" / "typescript" / "index.ts").as_uri()
        ts_code = (
            f"import {{ searchTranscripts, handoff }} from {json.dumps(ts_mod)};"
            f"const s = await searchTranscripts({json.dumps(query)});"
            f"const h = await handoff({json.dumps(target_uri)});"
            "console.log(JSON.stringify({hits: [...new Set((Array.isArray(s)?s:[]).map(x=>x.sessionUri))].sort(), handoffUri: h.sourceUri}));"
        )
        ts_proc = subprocess.run(
            ["node", *ts_flags, "--input-type=module", "-e", ts_code],
            capture_output=True,
            text=True,
            env=py_env,
            timeout=25,
            check=False,
        )
        if ts_proc.returncode != 0:
            return (
                {
                    "fingerprint": {"law": "law.cli_mcp_sdk_surface_parity", "checkpoint": "ts_sdk_parity", "code": "ts_sdk_failed"},
                    "diagnostics": ts_proc.stderr.strip() or ts_proc.stdout.strip(),
                },
                {},
            )
        ts_res = json.loads(ts_proc.stdout)
        if ts_res.get("hits") != cli_hits or ts_res.get("handoffUri") != target_uri:
            return (
                {
                    "fingerprint": {"law": "law.cli_mcp_sdk_surface_parity", "checkpoint": "ts_sdk_parity", "code": "ts_sdk_diverged"},
                    "diagnostics": f"TypeScript SDK diverged from CLI/MCP: ts={ts_res} cli_hits={cli_hits}",
                },
                {},
            )
        ts_checked = True

    return None, {"sessions_matched": len(cli_sessions), "python_sdk_checked": True, "ts_sdk_checked": ts_checked}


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

        viol, db_ev = _probe_historical_db_upgrades(resolved, tmp_dir)
        if viol is not None:
            return viol, reached, {}
        reached.add("followup.historical_db_upgraded")

        viol, md_ev, md_env = _probe_multi_driver_compatibility(resolved, tmp_dir)
        if viol is not None:
            return viol, reached, {}
        reached.add("followup.multi_driver_formats_indexed")

        viol, parity_ev = _probe_cli_mcp_sdk_parity(resolved, md_env)
        if viol is not None:
            return viol, reached, {}
        reached.add("followup.cli_mcp_sdk_parity_verified")

        viol, perf_ev = _probe_indexing_correctness_and_perf_budget(resolved, tmp_dir)
        if viol is not None:
            return viol, reached, {}
        reached.add("followup.indexing_idempotent_and_within_budget")

        viol, rel_ev = _probe_release_asset_and_upgrade_contract(resolved, tmp_dir)
        if viol is not None:
            return viol, reached, {}
        reached.add("followup.release_asset_and_install_verified")

        evidence = dict(cli_ev)
        evidence["vendor_non_intrusion"] = ro_ev
        evidence["sock_and_worktree"] = sock_ev
        evidence["mcp_state_machine"] = mcp_ev
        evidence["historical_db_upgrades"] = db_ev
        evidence["multi_driver_compat"] = md_ev
        evidence["cli_mcp_sdk_parity"] = parity_ev
        evidence["indexing_perf_budget"] = perf_ev
        evidence["release_asset_upgrade"] = rel_ev
        return None, reached, evidence


def probe_real_agents_cli() -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Backward-compatible wrapper returning (violation, evidence) for full live probe."""
    viol, _, ev = probe_real_agents_state_machine()
    return viol, ev


def _write_binary_mutant_shim(shim_path: Path, real_bin: str, mutant: str) -> None:
    """Create a fault-injecting executable wrapper around the real `agents` binary for one protocol mutant."""
    script = f"""#!/usr/bin/env python3
import json, os, sqlite3, subprocess, sys
from pathlib import Path

REAL_BIN = {real_bin!r}
MUTANT = {mutant!r}
args = sys.argv[1:]

if args[:1] == ["mcp"]:
    os.execv(REAL_BIN, [REAL_BIN, *args])

if MUTANT == "mutant.bin_vendor_dir_intrusion" and args[:1] == ["sync"]:
    codex_home = os.environ.get("CODEX_HOME")
    if codex_home:
        (Path(codex_home) / "intrusion_marker.tmp").write_text("mutated", encoding="utf-8")

if MUTANT == "mutant.bin_skip_skill_refresh_or_checksum_gate" and args[:2] == ["skill", "install"]:
    raise SystemExit(0)

proc = subprocess.run([REAL_BIN, *args], capture_output=True, text=True, check=False)
out = proc.stdout

if MUTANT == "mutant.bin_drop_legacy_subscription_ack_on_upgrade" and proc.returncode == 0:
    lap_home = os.environ.get("LAP_HOME")
    if lap_home:
        db = Path(lap_home) / "state.db"
        if db.is_file():
            try:
                conn = sqlite3.connect(db)
                conn.execute("UPDATE watch_subscriptions SET acked_event_seq = 0, delivery_state = 'queued_unread'")
                conn.commit()
                conn.close()
            except Exception:
                pass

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
        elif MUTANT == "mutant.bin_drop_multidriver_discovery" and args[:1] == ["ls"]:
            data["sessions"] = [s for s in (data.get("sessions") or []) if s.get("driver") not in ("opencode", "gemini-cli")]
            out = json.dumps(data) + "\\n"
        elif MUTANT == "mutant.bin_duplicate_incremental_index_or_budget_breach" and args[:1] == ["sync"] and "--full" not in args:
            data["eventsIndexed"] = 99
            out = json.dumps(data) + "\\n"
        elif MUTANT == "mutant.bin_cli_mcp_surface_divergence" and args[:1] == ["ls"]:
            for s in data.get("sessions") or []:
                s["wakeupCapability"] = "diverged_capability"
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
        if mutant == "mutant.bin_drop_legacy_subscription_ack_on_upgrade":
            viol, _ = _probe_historical_db_upgrades(str(shim), tmp_dir)
            return viol is not None
        if mutant == "mutant.bin_drop_multidriver_discovery":
            viol, _, _ = _probe_multi_driver_compatibility(str(shim), tmp_dir)
            return viol is not None
        if mutant == "mutant.bin_duplicate_incremental_index_or_budget_breach":
            viol, _ = _probe_indexing_correctness_and_perf_budget(str(shim), tmp_dir)
            return viol is not None
        if mutant == "mutant.bin_skip_skill_refresh_or_checksum_gate":
            viol, _ = _probe_release_asset_and_upgrade_contract(str(shim), tmp_dir)
            return viol is not None
        if mutant == "mutant.bin_cli_mcp_surface_divergence":
            viol, _, md_env = _probe_multi_driver_compatibility(agents_bin, tmp_dir)
            if viol is not None:
                return False
            viol2, _ = _probe_cli_mcp_sdk_parity(str(shim), md_env)
            return viol2 is not None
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
