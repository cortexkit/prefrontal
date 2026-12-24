#!/usr/bin/env python3
"""Generate the push-plaintext-v1 canonical fixture triples.

Run from any directory with:

    python3 test-vectors/push-plaintext-v1/generate.py

The values use ASCII strings and integer timestamps, so sorting object keys and
using compact JSON produces the RFC 8785 bytes for these fixtures.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent

VECTORS = {
    "ask-delivery": {
        "askId": "ask_pointer_only",
        "agentId": "agent-ada",
        "agentName": "Ada",
        "eventAtMs": 1000,
        "kind": "delivery",
        "machineId": "machine-from-hello",
    },
    "ask-delivery-question": {
        "askId": "ask_with_question",
        "eventAtMs": 1000,
        "kind": "delivery",
        "machineId": "machine-from-hello",
        "question": "Should the operator approve the launch?",
    },
    "ask-delivery-question-cut": {
        "askId": "ask_question_cut",
        "eventAtMs": 1001,
        "kind": "delivery",
        "machineId": "machine-from-hello",
        "question": "x" * 148 + "🧠…",
    },
    "ask-delivery-question-over-budget": {
        "askId": "ask_question_budget",
        "eventAtMs": 1001,
        "kind": "delivery",
        "machineId": "m" * 1900,
    },
    "ask-delivery-no-question": {
        "askId": "ask_whitespace_question",
        "eventAtMs": 1004,
        "kind": "delivery",
        "machineId": "machine-from-hello",
    },
    "ask-thread-update": {
        "askId": "ask_pointer_only",
        "agentId": "agent-ada",
        "agentName": "Ada",
        "eventAtMs": 2000,
        "excerpt": "The launch is ready. Checks passed.",
        "kind": "thread_update",
        "machineId": "machine-from-hello",
        "question": "Should the operator approve the launch?",
    },
    # Settlement sends the retraction and then the resolution with one
    # timestamp; core stamps the resolution one millisecond later so the
    # phone never sees a repeated stamp for the ask.
    "ask-retraction": {
        "askId": "ask_pointer_only",
        "eventAtMs": 3000,
        "kind": "retraction",
        "machineId": "machine-from-hello",
    },
    "ask-resolved": {
        "askId": "ask_pointer_only",
        "eventAtMs": 3001,
        "kind": "ask_resolved",
        "machineId": "machine-from-hello",
    },
    "ask-delivery-unresolved": {
        "askId": "ask_unresolved",
        "eventAtMs": 2000,
        "kind": "delivery",
        "machineId": "machine-from-hello",
        "question": "Should the operator approve the launch?",
    },
    "card-round-0-delivery": {
        "cardKind": "config_plan",
        "elicitationId": "el_reopened",
        "eventAtMs": 8000,
        "kind": "elicitation",
        "machineId": "machine-from-hello",
        "subject": "Grace in project CortexKit",
    },
    "card-round-0-retraction": {
        "elicitationId": "el_reopened",
        "eventAtMs": 8001,
        "kind": "retraction",
        "machineId": "machine-from-hello",
    },
    "card-round-1-delivery": {
        "cardKind": "config_plan",
        "elicitationId": "el_reopened",
        "eventAtMs": 8002,
        "kind": "elicitation",
        "machineId": "machine-from-hello",
        "round": 1,
        "subject": "Grace in project CortexKit",
    },
    "card-round-1-retraction": {
        "elicitationId": "el_reopened",
        "eventAtMs": 8003,
        "kind": "retraction",
        "machineId": "machine-from-hello",
        "round": 1,
    },
    "elicitation-delivery": {
        "agentId": "agent-grace",
        "agentName": "Grace",
        "elicitationId": "el_head",
        "eventAtMs": 3000,
        "kind": "elicitation",
        "machineId": "machine-from-hello",
    },
    "elicitation-retraction": {
        "elicitationId": "el_head",
        "eventAtMs": 4000,
        "kind": "retraction",
        "machineId": "machine-from-hello",
    },
    "card-consent-delivery": {
        "agentId": "agent-grace",
        "agentName": "Grace",
        "cardKind": "consent",
        "elicitationId": "el_consent",
        "eventAtMs": 7000,
        "kind": "elicitation",
        "machineId": "machine-from-hello",
        "subject": "Grace in project CortexKit",
    },
    "card-secret-use-delivery": {
        "agentId": "agent-grace",
        "agentName": "Grace",
        "cardKind": "secret_use",
        "elicitationId": "el_secret",
        "eventAtMs": 7001,
        "kind": "elicitation",
        "machineId": "machine-from-hello",
        "subject": "Grace in project CortexKit",
    },
    "card-quiet-delivery": {
        "agentId": "agent-grace",
        "agentName": "Grace",
        "cardKind": "secret_use",
        "elicitationId": "el_secret_quiet",
        "eventAtMs": 7005,
        "kind": "elicitation",
        "machineId": "machine-from-hello",
        "quiet": True,
        "subject": "Grace in project CortexKit",
    },
    "card-sandbox-escape-worker-delivery": {
        "agentId": "agent-grace",
        "agentName": "Grace",
        "cardKind": "sandbox_escape",
        "elicitationId": "el_sandbox_worker",
        "eventAtMs": 7003,
        "kind": "elicitation",
        "machineId": "machine-from-hello",
        "subject": "Grace in project CortexKit",
        "viaWorker": True,
    },
    "card-sandbox-escape-head-delivery": {
        "agentId": "agent-grace",
        "agentName": "Grace",
        "cardKind": "sandbox_escape",
        "elicitationId": "el_sandbox_head",
        "eventAtMs": 7004,
        "kind": "elicitation",
        "machineId": "machine-from-hello",
        "subject": "Grace in project CortexKit",
    },
    "card-retraction": {
        "elicitationId": "el_secret",
        "eventAtMs": 7002,
        "kind": "retraction",
        "machineId": "machine-from-hello",
    },
    "review-reply-one-note": {
        "agentId": "agent-ada",
        "agentName": "Ada",
        "eventAtMs": 5000,
        "fileName": "plan.md",
        "kind": "review_reply",
        "machineId": "machine-from-hello",
        "repliedNotes": 1,
        "reviewId": "rv_reply",
    },
    "review-reply-multi-note": {
        "agentId": "agent-ada",
        "agentName": "Ada",
        "eventAtMs": 5001,
        "fileName": "plan.md",
        "kind": "review_reply",
        "machineId": "machine-from-hello",
        "repliedNotes": 3,
        "reviewId": "rv_reply",
    },
    "room-mention": {
        "agentId": "agent-host",
        "agentName": "Host",
        "eventAtMs": 6000,
        "excerpt": "Deploy window moved @operator, please confirm",
        "kind": "room_mention",
        "machineId": "machine-from-hello",
        "postSeq": 4,
        "roomId": "rm_mention",
        "roomTitle": "Release planning",
    },
    "room-mention-floor": {
        "agentId": "agent-host",
        "agentName": "Host",
        "eventAtMs": 6001,
        "excerpt": "You have the floor",
        "kind": "room_mention",
        "machineId": "machine-from-hello",
        "postSeq": 5,
        "reason": "floor",
        "roomId": "rm_mention",
        "roomTitle": "Release planning",
    },
    "room-mention-unregistered": {
        "agentName": "Host",
        "eventAtMs": 6002,
        "excerpt": "Deploy window moved @operator, please confirm",
        "kind": "room_mention",
        "machineId": "machine-from-hello",
        "postSeq": 6,
        "roomId": "rm_mention",
        "roomTitle": "Release planning",
    },
}

# Elicitation notifications are scoped to the computer that sent the push.
for name, value in VECTORS.items():
    if name.startswith("card-") or name in {"elicitation-delivery", "elicitation-retraction"}:
        machine_hash = hashlib.sha256(value["machineId"].encode("utf-8")).hexdigest()[:16]
        value["notificationId"] = f'{value["elicitationId"]}.{machine_hash}'


def write_vector(name: str, value: dict[str, object]) -> None:
    readable = json.dumps(value, indent=2, ensure_ascii=False) + "\n"
    canonical = json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    digest = hashlib.sha256(canonical).hexdigest()
    (HERE / f"{name}.json").write_text(readable, encoding="utf-8")
    (HERE / f"{name}.jcs").write_bytes(canonical)
    (HERE / f"{name}.sha256").write_text(digest, encoding="ascii")


def write_manifest() -> None:
    files = sorted(
        path
        for path in HERE.iterdir()
        if path.is_file() and path.suffix in {".json", ".jcs", ".sha256"}
    )
    manifest = "".join(
        f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {path.name}\n"
        for path in files
    )
    (HERE / "SHA256SUMS").write_text(manifest, encoding="ascii")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--ask-thread-update", type=Path,
        help="sealed plaintext exported by the push sender test using CK_ASK_THREAD_UPDATE_VECTOR_OUTPUT",
    )
    args = parser.parse_args()
    if args.ask_thread_update:
        serving_value = json.loads(args.ask_thread_update.read_bytes())
        assert serving_value == VECTORS["ask-thread-update"]
        VECTORS["ask-thread-update"].update(serving_value)
    for vector_name, vector_value in VECTORS.items():
        write_vector(vector_name, vector_value)
    write_manifest()
