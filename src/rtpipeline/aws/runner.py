"""Operator CLI for the deployed stack: seed account history, send synthetic load, measure.

    python -m rtpipeline.aws.runner seed    --stack RealtimePayments-dev
    python -m rtpipeline.aws.runner reset   --stack RealtimePayments-dev   # clear tables + reseed
    python -m rtpipeline.aws.runner send    --stack RealtimePayments-dev --rate 200
    python -m rtpipeline.aws.runner measure --stack RealtimePayments-dev --out results-aws.json

Needs boto3 and your own AWS credentials (not used by the tests). Use the same --events/--seed
for send and measure so the parity check compares the same data.
"""

from __future__ import annotations

import argparse
import json
import time
from decimal import Decimal

from ..config import ScoringConfig, SimConfig
from ..events import ValidationError, generate, parse_event
from ..metrics import percentile
from ..scoring import FraudScorer
from .handler import _to_ddb


def seed_items(ds) -> list[dict]:
    """Account-state items equal to the local benchmark's warm start."""
    scorer = FraudScorer(ScoringConfig())
    scorer.warm_start(ds.history)
    return [{"account_id": a, **_to_ddb(scorer.export_state(a))} for a in sorted({e.account_id for e in ds.history})]


def expected_flags(ds) -> dict[str, bool]:
    """What the local scorer decides for every parseable event (the parity reference)."""
    scorer = FraudScorer(ScoringConfig())
    scorer.warm_start(ds.history)
    out = {}
    for raw in ds.events:
        try:
            out[raw["event_id"]] = scorer.score(parse_event(raw)).flagged
        except ValidationError:
            pass
    return out


def summarise(decisions: list[dict], expected: dict[str, bool], sent: int) -> dict:
    lat = sorted(float(d["latency_ms"]) for d in decisions)
    got = {d["event_id"]: bool(d["flagged"]) for d in decisions}
    comparable = [k for k in got if k in expected]
    mismatches = [k for k in comparable if got[k] != expected[k]]
    return {
        "events_sent": sent,
        "decisions_recorded": len(decisions),
        "latency_ms": {
            "p50": percentile(lat, 50) if lat else None,
            "p95": percentile(lat, 95) if lat else None,
            "p99": percentile(lat, 99) if lat else None,
            "max": lat[-1] if lat else None,
        },
        "parity_with_local_scorer": {
            "compared": len(comparable),
            "mismatches": len(mismatches),
            "note": "Mismatches can legitimately occur if Kinesis delivers events from different shards out of "
                    "global time order; per-account order is preserved.",
        },
        "caveats": [
            "Latency = Lambda decision time minus Kinesis approximateArrivalTimestamp (ms resolution); "
            "it excludes the producer to Kinesis leg.",
            "Cold starts are included.",
            "Single run, one region, synthetic load at the stated rate.",
        ],
    }


def _outputs(stack: str) -> dict:
    import boto3

    outs = boto3.client("cloudformation").describe_stacks(StackName=stack)["Stacks"][0]["Outputs"]
    return {o["OutputKey"]: o["OutputValue"] for o in outs}


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(prog="rtpipeline.aws.runner")
    ap.add_argument("cmd", choices=["seed", "reset", "send", "measure"])
    ap.add_argument("--stack", default="RealtimePayments-dev")
    ap.add_argument("--events", type=int, default=5000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--rate", type=float, default=200.0, help="events per second to send")
    ap.add_argument("--batch", type=int, default=10,
                    help="records per PutRecords call; large batches arrive as bursts and inflate measured latency")
    ap.add_argument("--out", default="results-aws.json")
    a = ap.parse_args(argv)

    import boto3

    ds = generate(SimConfig(seed=a.seed, n_events=a.events))
    out = _outputs(a.stack)
    ddb = boto3.resource("dynamodb")

    if a.cmd == "reset":
        # Clear both tables, then reseed, so a rerun starts from the same state as a fresh deploy.
        for name, key in ((out["DecisionsTable"], "event_id"), (out["StateTable"], "account_id")):
            tbl, n, kw = ddb.Table(name), 0, {"ProjectionExpression": key}
            with tbl.batch_writer() as bw:
                while True:
                    r = tbl.scan(**kw)
                    for it in r["Items"]:
                        bw.delete_item(Key={key: it[key]})
                        n += 1
                    if "LastEvaluatedKey" not in r:
                        break
                    kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]
            print(f"cleared {n} items from {name}")
        with ddb.Table(out["StateTable"]).batch_writer() as bw:
            for item in seed_items(ds):
                bw.put_item(Item=item)
        print(f"reseeded {len(seed_items(ds))} accounts")

    elif a.cmd == "seed":
        with ddb.Table(out["StateTable"]).batch_writer() as bw:
            for item in seed_items(ds):
                bw.put_item(Item=item)
        print(f"seeded {len(seed_items(ds))} accounts")

    elif a.cmd == "send":
        kin = boto3.client("kinesis")
        step = max(1, min(500, a.batch))
        t0 = time.time()
        for i in range(0, len(ds.events), step):
            chunk = ds.events[i:i + step]
            recs = [{"Data": json.dumps(e).encode(), "PartitionKey": str(e.get("account_id") or e.get("event_id") or "x")} for e in chunk]
            while recs:
                r = kin.put_records(StreamName=out["StreamName"], Records=recs)
                recs = [rec for rec, res in zip(recs, r["Records"]) if "ErrorCode" in res]
            time.sleep(max(0.0, t0 + (i + step) / a.rate - time.time()))
        print(f"sent {len(ds.events)} events in {time.time() - t0:.1f}s")

    else:
        tbl = ddb.Table(out["DecisionsTable"])
        items, kw = [], {}
        while True:
            r = tbl.scan(**kw)
            items += r["Items"]
            if "LastEvaluatedKey" not in r:
                break
            kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]
        res = summarise(items, expected_flags(ds), len(ds.events))
        res["meta"] = {"stack": a.stack, "seed": a.seed, "measured_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        with open(a.out, "w") as f:
            json.dump(res, f, indent=2, default=lambda o: float(o) if isinstance(o, Decimal) else str(o))
        print(json.dumps(res["latency_ms"]), res["parity_with_local_scorer"]["mismatches"], "mismatches")


if __name__ == "__main__":
    main()
