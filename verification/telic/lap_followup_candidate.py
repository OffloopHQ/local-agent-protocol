#!/usr/bin/env python3
"""Independent Telic external Candidate & Certification Sink plugin (`telic.plugin/1`).

Owned by `local-agent-protocol` (`verification/telic/`).

Demonstrates bounded convergence against `lap_followup_oracle.py`:
  - Attempt 1 reproduces the real dogfood regression (delegating without auto-subscribing),
    staging `on_scope_commit` effect `lap_followup.certify_behavior` (HELD pre-release by Telic).
  - Attempt 2 reads `attempt_ctx.prior_verdicts` (shrunk counterexample) and repairs the policy,
    allowing Telic to admit `CulminationWitness` and release `lap_followup.certify_behavior` once.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

IMPLEMENTATION_ID = "telic.plugin.lap-followup-candidate"
REVISION = "lap-followup-candidate-v1"
PLUGIN_VERSION = "telic.plugin/1"


def handle_request(req: dict[str, Any]) -> dict[str, Any]:
    req_type = req.get("type")

    if req_type == "describe":
        return {
            "type": "manifest",
            "manifest": {
                "plugin_version": PLUGIN_VERSION,
                "implementation_id": IMPLEMENTATION_ID,
                "components": {
                    "lap_followup.propose_policy": {"implementation_revision": REVISION},
                },
                "effects": {
                    "lap_followup.certify_behavior": {
                        "implementation_revision": REVISION,
                        "can_reconcile": True,
                    },
                },
            },
        }

    if req_type == "call" and req.get("component") == "lap_followup.propose_policy":
        inp = req.get("input") or {}
        ctx = inp.get("attempt_ctx") or {}
        attempt = int(ctx.get("attempt", 1))
        prior = ctx.get("prior_verdicts") or []

        if attempt == 1 and len(prior) == 0:
            # Attempt 1 reproduces the dogfood bug: delegating without auto-subscribing.
            candidate = {
                "candidate_id": "lap-followup-policy-v1-missing-autosub",
                "policy": {
                    "auto_subscribe_on_delegation": False,
                    "strict_delivery_vs_read_ack": True,
                    "escalate_on_blocked": True,
                    "verify_and_resubscribe_on_failure": True,
                    "coalesce_dedup_key": True,
                    "require_bounded_ttl": True,
                    "cancel_subscriptions_on_close": True,
                    "progress_throttle_ms": 5000,
                },
            }
        else:
            # Attempt 2 repairs against the shrunk counterexample in prior_verdicts.
            candidate = {
                "candidate_id": "lap-followup-policy-v2-verified",
                "repaired_from_attempts": len(prior),
                "policy": {
                    "auto_subscribe_on_delegation": True,
                    "strict_delivery_vs_read_ack": True,
                    "escalate_on_blocked": True,
                    "verify_and_resubscribe_on_failure": True,
                    "coalesce_dedup_key": True,
                    "require_bounded_ttl": True,
                    "cancel_subscriptions_on_close": True,
                    "progress_throttle_ms": 5000,
                },
            }
        return {"type": "call_result", "value": candidate}

    if req_type == "prepare_effect":
        return {"type": "prepared"}

    if req_type == "dispatch_effect":
        intent_id = str(req.get("intent_id", ""))
        attempt = req.get("attempt")
        inp = req.get("input") or {}
        receipt_path = os.environ.get("TELIC_LAP_CERT_RECEIPT")
        receipt = {
            "certified": True,
            "intent_id": intent_id,
            "candidate_id": inp.get("candidate_id"),
        }
        if receipt_path:
            Path(receipt_path).write_text(
                json.dumps(receipt, sort_keys=True) + "\n", encoding="utf-8"
            )
        return {
            "type": "effect_result",
            "attempt": attempt,
            "outcome": "applied",
            "value": receipt,
        }

    if req_type == "reconcile_effect":
        intent_id = str(req.get("intent_id", ""))
        attempt = req.get("attempt")
        receipt_path = os.environ.get("TELIC_LAP_CERT_RECEIPT")
        if receipt_path and Path(receipt_path).is_file():
            existing = json.loads(Path(receipt_path).read_text(encoding="utf-8"))
            if existing.get("intent_id") == intent_id:
                return {
                    "type": "reconciliation_result",
                    "attempt": attempt,
                    "resolution": "confirmed_applied",
                    "value": existing,
                }
        return {
            "type": "reconciliation_result",
            "attempt": attempt,
            "resolution": "confirmed_not_applied",
            "value": None,
        }

    return {
        "type": "defect",
        "code": "unsupported_request",
        "message": f"lap-followup-candidate does not handle request {req_type!r}",
    }


def main() -> None:
    raw = sys.stdin.read()
    req = json.loads(raw)
    resp = handle_request(req)
    sys.stdout.write(json.dumps(resp, separators=(",", ":")))
    sys.stdout.flush()


if __name__ == "__main__":
    main()
