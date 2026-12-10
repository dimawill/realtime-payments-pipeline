"""Turn decisions into the numbers that matter: latency, fraud stopped, gross exposure."""

from __future__ import annotations

from .config import DAY_S, ExposureConfig
from .events import Dataset
from .pipelines import Decision


def percentile(sorted_vals: list[float], q: float) -> float:
    """Linear-interpolated percentile on an already-sorted list. q in [0, 100]."""
    if not sorted_vals:
        return float("nan")
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    pos = (len(sorted_vals) - 1) * q / 100.0
    lo = int(pos)
    hi = min(lo + 1, len(sorted_vals) - 1)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (pos - lo)


def latency_stats(latencies_s: list[float]) -> dict:
    s = sorted(latencies_s)
    return {
        "p50_s": percentile(s, 50),
        "p95_s": percentile(s, 95),
        "p99_s": percentile(s, 99),
        "max_s": s[-1] if s else float("nan"),
        "mean_s": sum(s) / len(s) if s else float("nan"),
    }


def evaluate(decisions: dict[str, Decision], ds: Dataset, exposure: ExposureConfig) -> dict:
    """Outcome of a pipeline against ground truth.

    A fraud payment is *stopped* only if it was flagged AND the decision arrived inside
    the release window. Anything else is *unstopped*; its gross reimbursement exposure
    is min(amount, cap). Gross means before any cost-sharing between firms or recoveries.
    """
    ts_by_id = {e["event_id"]: e["ts"] for e in ds.events}
    amt_by_id = {e["event_id"]: e["amount_gbp"] for e in ds.events}

    fraud_total = sum(1 for v in ds.labels.values() if v)
    detected = stopped = 0
    exposure_gbp = 0.0
    hourly = [0.0] * 24
    legit_decided = legit_flagged = 0

    for eid, is_fraud in ds.labels.items():
        d = decisions.get(eid)
        if not is_fraud:
            if d is not None:
                legit_decided += 1
                legit_flagged += d.flagged
            continue
        if d is not None and d.flagged:
            detected += 1
        if d is not None and d.flagged and d.latency_s <= exposure.release_window_s:
            stopped += 1
        else:
            loss = min(float(amt_by_id[eid]), exposure.reimbursement_cap_gbp)
            exposure_gbp += loss
            hourly[min(int((ts_by_id[eid] % DAY_S) // 3600), 23)] += loss

    cumulative, running = [], 0.0
    for h in hourly:
        running += h
        cumulative.append(round(running, 2))

    return {
        "decided_events": len(decisions),
        "fraud_events": fraud_total,
        "fraud_detected": detected,
        "fraud_stopped_before_release": stopped,
        "fraud_stopped_pct": round(100.0 * stopped / fraud_total, 1) if fraud_total else 0.0,
        "fraud_unstopped": fraud_total - stopped,
        "gross_exposure_gbp": round(exposure_gbp, 2),
        "cumulative_exposure_by_hour_gbp": cumulative,
        "legit_decided": legit_decided,
        "legit_flagged": legit_flagged,
        "legit_flag_rate_pct": round(100.0 * legit_flagged / legit_decided, 2) if legit_decided else 0.0,
        "latency": latency_stats([d.latency_s for d in decisions.values()]),
    }
