from rtpipeline.config import BATCH_SCHEDULES, ExposureConfig, ScoringConfig, SimConfig
from rtpipeline.events import PaymentEvent, generate
from rtpipeline.pipelines import run_batch, run_stream
from rtpipeline.scoring import FraudScorer


def _hist(acct="a", n=10, amount=100.0, payee="p0"):
    return [PaymentEvent(f"h{i}", -1.0, acct, payee, amount, "faster_payments") for i in range(n)]


def test_scorer_flags_new_payee_with_very_large_amount():
    s = FraudScorer()
    s.warm_start(_hist())
    ev = PaymentEvent("x", 40_000.0, "a", "ext_new", 1500.0, "faster_payments")  # 15x mean, daytime
    out = s.score(ev)
    assert out.flagged and {"new_payee", "large_amount", "very_large_amount"} <= set(out.reasons)
    assert out.points == 75


def test_scorer_does_not_flag_ordinary_payment():
    s = FraudScorer()
    s.warm_start(_hist())
    assert not s.score(PaymentEvent("x", 40_000.0, "a", "p0", 95.0, "faster_payments")).flagged


def test_event_never_scores_against_itself():
    s = FraudScorer()
    s.warm_start(_hist())
    first = s.score(PaymentEvent("x", 40_000.0, "a", "ext_new", 150.0, "faster_payments"))
    second = s.score(PaymentEvent("y", 40_100.0, "a", "ext_new", 150.0, "faster_payments"))
    assert "new_payee" in first.reasons and "new_payee" not in second.reasons


def test_cold_account_is_not_scored_on_history_rules():
    out = FraudScorer().score(PaymentEvent("x", 40_000.0, "cold", "ext", 9_999.0, "faster_payments"))
    assert out.reasons == () and not out.flagged


def test_velocity_rule_fires_on_third_payment_in_window():
    s = FraudScorer(ScoringConfig())
    s.warm_start(_hist())
    reasons = [s.score(PaymentEvent(f"v{i}", 40_000.0 + i * 20, "a", "p0", 100.0, "faster_payments")).reasons for i in range(3)]
    assert "velocity" not in reasons[0] and "velocity" not in reasons[1] and "velocity" in reasons[2]


def _flagged(decisions, ids):
    return {i for i in ids if decisions[i].flagged}


def test_pipelines_make_identical_decisions_on_clean_data():
    """The whole comparison rests on this: only timing may differ between pipelines."""
    sim = SimConfig(n_events=8000, n_accounts=120, malformed_rate=0.0)
    ds = generate(sim)
    exp = ExposureConfig()
    stream = run_stream(ds.events, sim, exp, history=ds.history)
    ids = {e["event_id"] for e in ds.events}
    assert set(stream.decisions) == ids
    for name, (interval, phase) in BATCH_SCHEDULES.items():
        batch = run_batch(ds.events, interval, phase, history=ds.history)
        assert set(batch.decisions) == ids, name
        assert _flagged(batch.decisions, ids) == _flagged(stream.decisions, ids), name
        assert all(batch.decisions[i].points == stream.decisions[i].points for i in ids), name


def test_stream_latency_is_orders_of_magnitude_below_batch():
    sim = SimConfig(n_events=4000, n_accounts=80)
    ds = generate(sim)
    exp = ExposureConfig()
    stream = run_stream(ds.events, sim, exp, history=ds.history)
    batch = run_batch(ds.events, 3600.0, 0.0, history=ds.history)
    primary = [d.latency_s for i, d in stream.decisions.items() if i not in stream.replayed_ids]
    assert max(primary) < exp.release_window_s
    assert min(d.latency_s for d in batch.decisions.values()) > 0
    assert sum(d.latency_s for d in batch.decisions.values()) / len(batch.decisions) > 100 * (sum(primary) / len(primary))


def test_dlq_recovers_repairable_and_keeps_unrepairable():
    sim = SimConfig(n_events=8000, n_accounts=120)
    ds = generate(sim)
    stream = run_stream(ds.events, sim, ExposureConfig(), history=ds.history)
    by_kind = {k: sum(1 for v in ds.malformed.values() if v == k) for k in set(ds.malformed.values())}
    assert stream.extra["dlq_total"] == len(ds.malformed)
    assert stream.extra["dlq_replayed"] == by_kind.get("amount_not_numeric", 0)
    assert stream.replayed_ids == {eid for eid, k in ds.malformed.items() if k == "amount_not_numeric"}
    assert stream.extra["dlq_unrecovered"].get("missing_account_id", 0) == by_kind.get("missing_account_id", 0)
    # Batch has no replay path: everything malformed stays rejected.
    batch = run_batch(ds.events, 3600.0, 0.0, history=ds.history)
    assert sum(batch.rejected.values()) == len(ds.malformed)


def test_replay_can_be_disabled():
    sim = SimConfig(n_events=4000, n_accounts=80)
    ds = generate(sim)
    stream = run_stream(ds.events, sim, ExposureConfig(), replay_dlq=False, history=ds.history)
    assert stream.extra["dlq_replayed"] == 0 and sum(stream.rejected.values()) == len(ds.malformed)
