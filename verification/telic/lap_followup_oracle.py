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

import json
import os
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

IMPLEMENTATION_ID = "telic.plugin.lap-followup-oracle"
REVISION = "lap-followup-oracle-v1"
PLUGIN_VERSION = "telic.plugin/1"

ALL_CALIBRATION_MUTANTS = [
    "mutant.skip_auto_subscribe_on_delegation",
    "mutant.conflate_delivered_with_read_acked",
    "mutant.drop_blocked_event",
    "mutant.close_without_verification_resubscribe",
    "mutant.duplicate_subscription_leak",
    "mutant.unbounded_watch_no_expiry",
    "mutant.skip_cancel_on_close",
]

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


def probe_real_agents_cli() -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Hermetic black-box probe against the candidate `agents` binary (never touches host ~/.agents/lap)."""
    agents_bin = resolve_agents_binary()
    if not agents_bin:
        return (
            {
                "fingerprint": {
                    "law": "law.real_agents_cli_contract",
                    "checkpoint": "binary_discovery",
                    "code": "agents_binary_not_found",
                },
                "diagnostics": "LAP `agents` binary not found in LAP_AGENTS_BIN, repo bin/agents, or PATH",
            },
            {},
        )

    with tempfile.TemporaryDirectory(prefix="telic-lap-probe-") as tmp_dir:
        env = dict(os.environ)
        env["LAP_HOME"] = os.path.join(tmp_dir, "lap-home")
        env["HOME"] = os.path.join(tmp_dir, "home")
        env["XDG_RUNTIME_DIR"] = os.path.join(tmp_dir, "xdg-runtime")
        env["LAP_CODEX_HOME"] = os.path.join(tmp_dir, "codex")
        env["LAP_CLAUDE_HOME"] = os.path.join(tmp_dir, "claude")
        env["LAP_ANTIGRAVITY_HOME"] = os.path.join(tmp_dir, "antigravity")
        for key in (
            "LAP_HOME",
            "HOME",
            "XDG_RUNTIME_DIR",
            "LAP_CODEX_HOME",
            "LAP_CLAUDE_HOME",
            "LAP_ANTIGRAVITY_HOME",
        ):
            os.makedirs(env[key], mode=0o700, exist_ok=True)

        # 1. Verify required LAP follow-up RPC catalog via `agents api list --json`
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

        # 2. Run an isolated mailbox send + inbox roundtrip to verify deliveryActual vs read_acked separation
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
        if matched[0].get("ackedAt"):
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
        probe_viol, probe_evidence = probe_real_agents_cli()
        if probe_viol is not None:
            return {
                "status": "violated",
                "fingerprint": probe_viol["fingerprint"],
                "counterexample": {"driver_id": "oracle.lap_followup", "probe": "real_agents_cli"},
                "diagnostics": probe_viol["diagnostics"],
            }
        reached.add("followup.real_agents_probed")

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
            killed: list[str] = []
            survived: list[str] = []
            ref = reference_policy()
            for m in mutants:
                verdict = run_verification(ref, seed, cases, max_steps, mutant=m, run_live_probe=False)
                if verdict.get("status") == "violated":
                    killed.append(m)
                else:
                    survived.append(m)
            return {"type": "call_result", "value": {"killed": killed, "survived": survived}}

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
