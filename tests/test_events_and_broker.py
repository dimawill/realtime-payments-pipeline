import math

import pytest

from rtpipeline.broker import Broker, Consumer
from rtpipeline.config import SimConfig
from rtpipeline.events import ValidationError, generate, parse_event, repair_event

GOOD = {"event_id": "e1", "ts": 10.0, "account_id": "a", "payee_id": "p", "amount_gbp": 12.5, "channel": "faster_payments"}


def test_parse_valid():
    ev = parse_event(GOOD)
    assert ev.amount_gbp == 12.5 and ev.account_id == "a"


@pytest.mark.parametrize(
    "patch,reason",
    [
        ({"account_id": None}, "missing_account_id"),
        ({"payee_id": ""}, "missing_payee_id"),
        ({"amount_gbp": "12.50"}, "amount_not_numeric"),
        ({"amount_gbp": True}, "amount_not_numeric"),
        ({"amount_gbp": -1}, "amount_non_positive"),
        ({"amount_gbp": 0}, "amount_non_positive"),
        ({"amount_gbp": math.nan}, "amount_non_positive"),
        ({"ts": "noon"}, "bad_timestamp"),
    ],
)
def test_parse_rejects_with_stable_reason(patch, reason):
    with pytest.raises(ValidationError) as exc:
        parse_event({**GOOD, **patch})
    assert exc.value.reason == reason


def test_repair_only_fixes_numeric_strings():
    fixed = repair_event({**GOOD, "amount_gbp": "£1,250.40"}, "amount_not_numeric")
    assert fixed is not None and fixed["amount_gbp"] == 1250.40
    assert repair_event({**GOOD, "amount_gbp": "lots"}, "amount_not_numeric") is None
    assert repair_event({**GOOD, "amount_gbp": -5}, "amount_non_positive") is None
    assert repair_event({**GOOD, "account_id": None}, "missing_account_id") is None


def test_generator_is_deterministic_and_label_free():
    cfg = SimConfig(n_events=3000, n_accounts=50)
    a, b = generate(cfg), generate(cfg)
    assert a.events == b.events and a.labels == b.labels
    assert all("is_fraud" not in e and "label" not in e for e in a.events)
    assert len(a.events) == cfg.n_events
    assert sum(a.labels.values()) >= round(cfg.n_events * cfg.fraud_rate)
    assert len(a.history) == cfg.n_accounts * 30


def test_generator_never_corrupts_fraud_events():
    ds = generate(SimConfig(n_events=5000, n_accounts=80))
    assert ds.malformed
    assert not any(ds.labels[eid] for eid in ds.malformed)


def test_same_key_same_partition_and_order_preserved():
    br = Broker(partitions=4)
    recs = [br.produce("t", "acct-1", {"i": i}) for i in range(20)]
    assert len({r.partition for r in recs}) == 1
    assert [r.offset for r in recs] == list(range(20))
    c = Consumer(br, "t")
    got = []
    while batch := c.poll(7):
        got += batch
    assert [r.value["i"] for r in got] == list(range(20))
    assert c.lag() == 0


def test_consumer_lag_tracks_unread():
    br = Broker(partitions=2)
    for i in range(10):
        br.produce("t", f"k{i}", {"i": i})
    c = Consumer(br, "t")
    assert c.lag() == 10
    c.poll(4)
    assert c.lag() == 6
