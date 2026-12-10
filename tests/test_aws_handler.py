"""The Lambda handler must make the same decisions as the in-memory scorer (state in a store)."""
import base64
import json
from decimal import Decimal

from rtpipeline.aws.handler import handler, process_record
from rtpipeline import aws
import rtpipeline.aws.handler as h
from rtpipeline.config import ScoringConfig, SimConfig
from rtpipeline.events import generate, parse_event, ValidationError
from rtpipeline.scoring import FraudScorer


class FakeTable:
    def __init__(self, key):
        self.key, self.items = key, {}

    def get_item(self, Key, ConsistentRead=False):
        v = self.items.get(Key[self.key])
        return {"Item": v} if v else {}

    def put_item(self, Item):
        # DynamoDB rejects floats; mimic that so the handler can't regress to floats.
        for val in Item.values():
            assert not isinstance(val, float), "DynamoDB does not accept float"
        self.items[Item[self.key]] = Item


class FakeSQS:
    def __init__(self):
        self.sent = []

    def send_message(self, QueueUrl, MessageBody):
        self.sent.append(json.loads(MessageBody))


def _wire(monkeypatch):
    state, dec, sqs = FakeTable("account_id"), FakeTable("event_id"), FakeSQS()
    monkeypatch.setattr(h, "_clients", {"state": state, "decisions": dec, "sqs": sqs})
    monkeypatch.setenv("DLQ_URL", "q")
    return state, dec, sqs


def _kinesis(raws):
    return {"Records": [{"kinesis": {"data": base64.b64encode(json.dumps(r).encode()).decode(),
                                     "approximateArrivalTimestamp": 1000.0}} for r in raws]}


def test_handler_matches_in_memory_scorer(monkeypatch):
    state, dec, sqs = _wire(monkeypatch)
    ds = generate(SimConfig(n_accounts=40, n_events=1500))
    local = FraudScorer(ScoringConfig())
    # seed state table exactly as scripts/aws_run.py does: warm-start then export
    seeder = FraudScorer(ScoringConfig())
    seeder.warm_start(ds.history)
    local.warm_start(ds.history)
    for acc in {e.account_id for e in ds.history}:
        state.items[acc] = {"account_id": acc, **h._to_ddb(seeder.export_state(acc))}

    expected, dead = {}, 0
    for raw in ds.events:
        try:
            expected[raw["event_id"]] = local.score(parse_event(raw)).flagged
        except ValidationError:
            dead += 1
    for i in range(0, len(ds.events), 100):
        handler(_kinesis(ds.events[i:i + 100]), None)

    got = {k: v["flagged"] for k, v in dec.items.items()}
    assert got == expected
    assert len(sqs.sent) == dead and dead > 0
    assert any(expected.values())


def test_retried_event_is_not_scored_twice(monkeypatch):
    state, dec, _ = _wire(monkeypatch)
    raw = {"event_id": "e1", "ts": 100.0, "account_id": "a", "payee_id": "p", "amount_gbp": 10.0, "channel": "FPS"}
    handler(_kinesis([raw]), None)
    n_before = state.items["a"]["n"]
    out = handler(_kinesis([raw]), None)
    assert out["duplicate"] == 1 and state.items["a"]["n"] == n_before


def test_latency_is_decision_minus_arrival(monkeypatch):
    state, dec, sqs = _wire(monkeypatch)
    raw = {"event_id": "e1", "ts": 100.0, "account_id": "a", "payee_id": "p", "amount_gbp": 10.0, "channel": "FPS"}
    process_record(raw, 1000.0, FraudScorer(), state, dec, sqs, "q", now=lambda: 1000.25)
    assert dec.items["e1"]["latency_ms"] == Decimal("250.0")


def test_runner_summary_and_seed():
    from rtpipeline.aws.runner import expected_flags, seed_items, summarise

    ds = generate(SimConfig(n_accounts=20, n_events=400))
    assert len(seed_items(ds)) == 20
    exp = expected_flags(ds)
    decisions = [{"event_id": k, "flagged": v, "latency_ms": Decimal(i + 1)} for i, (k, v) in enumerate(exp.items())]
    s = summarise(decisions, exp, len(ds.events))
    assert s["parity_with_local_scorer"]["mismatches"] == 0
    assert s["latency_ms"]["max"] == len(exp)
    decisions[0]["flagged"] = not decisions[0]["flagged"]
    assert summarise(decisions, exp, 1)["parity_with_local_scorer"]["mismatches"] == 1
