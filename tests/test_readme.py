"""Guard against the README drifting from the benchmark it quotes."""

from pathlib import Path

from rtpipeline.benchmark import run_benchmark

README = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")


def _hours(seconds: float) -> str:
    return f"{seconds / 3600:.1f} h"


def test_readme_figures_match_a_fresh_default_run():
    r = run_benchmark()
    s, b = r["streaming"], r["batch"]
    expected = [
        f"{s['fraud_stopped_pct']}%",
        f"£{s['gross_exposure_gbp']:,.0f}",
        f"£{b['nightly_0200']['gross_exposure_gbp']:,.0f}",
        f"{s['fraud_events']} planted fraud events",
        f"{s['fraud_events'] - s['fraud_stopped_before_release']} of the {s['fraud_events']}",
        f"{s['legit_flagged']} of {s['legit_decided']:,}",
        _hours(b["nightly_0200"]["latency"]["p50_s"]),
        _hours(b["every_4h"]["latency"]["p50_s"]),
    ]
    missing = [e for e in expected if e not in README]
    assert not missing, f"README is out of date; missing: {missing}"
    assert all(v["fraud_stopped_pct"] == 0.0 for v in b.values()) and "0.0%" in README
