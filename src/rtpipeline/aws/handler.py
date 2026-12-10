"""Lambda handler: Kinesis batch in, fraud decision out.

The scoring logic is the SAME FraudScorer used by the local benchmark. Only the state store
differs: account state lives in DynamoDB instead of process memory.

Ordering: the producer uses account_id as the Kinesis partition key, so one account's events
always land on one shard and are delivered to the function in order. The event source mapping
runs one concurrent invocation per shard, so there is no concurrent writer for an account.

Latency recorded per event = decision time - Kinesis approximateArrivalTimestamp. It excludes
the producer -> Kinesis leg and has millisecond resolution (that is what Kinesis exposes).
"""

from __future__ import annotations

import base64
import json
import os
import time
from decimal import Decimal

from ..config import ScoringConfig
from ..events import ValidationError, parse_event
from ..scoring import FraudScorer

_clients: dict = {}


def _aws():
    """Create boto3 clients once per container; created lazily so tests need no boto3."""
    if not _clients:
        import boto3

        ddb = boto3.resource("dynamodb")
        _clients["state"] = ddb.Table(os.environ["STATE_TABLE"])
        _clients["decisions"] = ddb.Table(os.environ["DECISIONS_TABLE"])
        _clients["sqs"] = boto3.client("sqs")
    return _clients


def _to_ddb(snapshot: dict) -> dict:
    return {
        "n": snapshot["n"],
        "mean": Decimal(repr(snapshot["mean"])),
        "payees": set(snapshot["payees"]),
        "recent": [Decimal(repr(t)) for t in snapshot["recent"]],
    }


def _from_ddb(item: dict | None) -> dict | None:
    if not item:
        return None
    return {
        "n": int(item["n"]),
        "mean": float(item["mean"]),
        "payees": list(item["payees"]),
        "recent": [float(t) for t in item["recent"]],
    }


def process_record(raw: dict, arrival_s: float, scorer: FraudScorer, state_tbl, decisions_tbl, sqs, dlq_url, now=time.time):
    """Handle one decoded payment. Returns 'scored', 'flagged', 'dead' or 'duplicate'."""
    try:
        ev = parse_event(raw)
    except ValidationError as err:
        sqs.send_message(QueueUrl=dlq_url, MessageBody=json.dumps({"reason": err.reason, "original": raw}))
        return "dead"

    # Kinesis is at-least-once: a retried batch must not score (and update state for) an event twice.
    if decisions_tbl.get_item(Key={"event_id": ev.event_id}, ConsistentRead=True).get("Item"):
        return "duplicate"

    got = state_tbl.get_item(Key={"account_id": ev.account_id}, ConsistentRead=True).get("Item")
    scorer.import_state(ev.account_id, _from_ddb(got))
    sc = scorer.score(ev)
    state_tbl.put_item(Item={"account_id": ev.account_id, **_to_ddb(scorer.export_state(ev.account_id))})

    decided = now()
    decisions_tbl.put_item(
        Item={
            "event_id": ev.event_id,
            "account_id": ev.account_id,
            "flagged": sc.flagged,
            "points": sc.points,
            "reasons": list(sc.reasons),
            "latency_ms": Decimal(str(round((decided - arrival_s) * 1000.0, 1))),
            "expires_at": int(decided) + 86_400,
        }
    )
    return "flagged" if sc.flagged else "scored"


def handler(event, context):
    c = _aws()
    scorer = FraudScorer(ScoringConfig())
    counts = {"scored": 0, "flagged": 0, "dead": 0, "duplicate": 0}
    for rec in event["Records"]:
        k = rec["kinesis"]
        raw = json.loads(base64.b64decode(k["data"]))
        outcome = process_record(
            raw, float(k["approximateArrivalTimestamp"]), scorer, c["state"], c["decisions"], c["sqs"], os.environ["DLQ_URL"]
        )
        counts[outcome] += 1
    print(json.dumps({"batch": len(event["Records"]), **counts}))
    return counts
