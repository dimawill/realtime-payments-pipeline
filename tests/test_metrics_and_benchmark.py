import math

from rtpipeline.benchmark import run_benchmark
from rtpipeline.config import ExposureConfig, SimConfig
from rtpipeline.events import Dataset
from rtpipeline.metrics import evaluate, percentile
from rtpipeline.pipelines import Decision


def test_percentile_interpolates():
    assert percentile([1, 2, 3, 4], 50) == 2.5
    assert percentile([5], 99) == 5
    assert math.isnan(percentile([], 50))


def _ds():
    ev = lambda i, amt, ts: {"event_id": i, "ts": ts, "account_id": "a", "payee_id": "p", "amount_gbp": amt}
    events = [ev("f_fast", 1000.0, 3600.0), ev("f_slow", 2000.0, 7200.0), ev("f_missed", 500.0, 10800.0),
              ev("f_huge", 200_000.0, 14400.0), ev("legit", 50.0, 20000.0)]
    labels = {"f_fast": True, "f_slow": True, "f_missed": True, "f_huge": True, "legit": False}
    return Dataset(events=events, labels=labels)


def test_stopped_requires_flag_and_inside_release_window():
    exp = ExposureConfig(release_window_s=2.0, reimbursement_cap_gbp=85_000.0)
    d = {
        "f_fast": Decision("f_fast", 0.005, True, 75),     # stopped
        "f_slow": Decision("f_slow", 3.0, True, 75),       # flagged but too late
        "f_missed": Decision("f_missed", 0.005, False, 10),  # fast but not flagged
        "f_huge": Decision("f_huge", 5000.0, True, 75),    # late, and capped
        "legit": Decision("legit", 0.005, False, 0),
    }
    out = evaluate(d, _ds(), exp)
    assert out["fraud_events"] == 4
    assert out["fraud_detected"] == 3
    assert out["fraud_stopped_before_release"] == 1
    assert out["gross_exposure_gbp"] == 2000.0 + 500.0 + 85_000.0  # cap applied to the 200k payment
    assert out["cumulative_exposure_by_hour_gbp"][-1] == out["gross_exposure_gbp"]


def test_legit_flags_are_counted_not_hidden():
    d = {"legit": Decision("legit", 0.005, True, 70)}
    out = evaluate(d, _ds(), ExposureConfig())
    assert out["legit_flagged"] == 1 and out["legit_decided"] == 1


def test_benchmark_is_reproducible_for_a_seed_and_self_describing():
    sim = SimConfig(n_events=5000, n_accounts=100)
    a, b = run_benchmark(sim), run_benchmark(sim)
    keys = ["fraud_events", "fraud_detected", "fraud_stopped_before_release", "gross_exposure_gbp", "legit_flagged"]
    for k in keys:
        assert a["streaming"][k] == b["streaming"][k]
        for name in a["batch"]:
            assert a["batch"][name][k] == b["batch"][name][k]
    assert a["assumptions"] and a["meta"]["seed"] == sim.seed
    # The structural result: no batch cadence can beat a 2 s release window, streaming can.
    assert all(v["fraud_stopped_before_release"] == 0 for v in a["batch"].values())
    assert a["streaming"]["fraud_stopped_before_release"] == a["streaming"]["fraud_detected"] > 0
    assert a["streaming"]["gross_exposure_gbp"] < a["batch"]["nightly_0200"]["gross_exposure_gbp"]
