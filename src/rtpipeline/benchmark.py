"""Run the full comparison and emit one self-describing results.json."""

from __future__ import annotations

import platform
import sys

from .config import BATCH_SCHEDULES, ExposureConfig, ScoringConfig, SimConfig
from .events import generate
from .metrics import evaluate, latency_stats, percentile
from .pipelines import run_batch, run_stream

ASSUMPTIONS = [
    "All data is synthetic and seeded. Nothing here is drawn from a real firm or real customers.",
    "Fraud scoring is a transparent rule set shared by both pipelines, so decisions are identical and only timing differs. "
    "It is not a model-quality claim and detection rates should not be read as real-world performance.",
    "Batch latency is modelled from the schedule (wait until the next run) plus that run's measured compute time.",
    "Streaming processing time is measured per event on this machine and varies by hardware; the broker-to-consumer hop is a modelled constant.",
    "The in-process broker reproduces Kafka-style semantics (keyed partitions, offsets, a DLQ) but is not Kafka.",
    "A payment is 'stopped' only if it is flagged and the decision lands inside the release window.",
    "Exposure is gross: min(amount, cap) summed over unstopped fraud, before any cost-sharing between firms, recoveries or optional excess.",
    "The reimbursement cap and scope (Faster Payments and CHAPS, from 7 Oct 2024) follow the PSR's published APP scam rules; confirm against current rules before relying on them.",
    "The streaming consumer is assumed to keep up with arrival rate. The in-process capacity figure excludes network, serialisation and disk I/O, so it is an upper bound, not a sizing guide.",
    "Headline streaming latency is dominated by the modelled 5 ms hop; the measured in-process compute is microseconds. A real Kafka deployment would need to be measured.",
    "Synthetic legitimate traffic is cleaner than real traffic, so the false-positive count is optimistic. Holding legitimate payments is a real customer cost of real-time blocking.",
]


def run_benchmark(
    sim: SimConfig | None = None,
    exposure: ExposureConfig | None = None,
    scoring: ScoringConfig | None = None,
) -> dict:
    sim, exposure, scoring = sim or SimConfig(), exposure or ExposureConfig(), scoring or ScoringConfig()
    ds = generate(sim)

    # ---- streaming
    stream = run_stream(ds.events, sim, exposure, scoring, history=ds.history)
    stream_eval = evaluate(stream.decisions, ds, exposure)
    proc_ms = sorted(n / 1e6 for n in stream.processing_ns)
    total_proc_s = sum(stream.processing_ns) / 1e9
    per_second: dict[int, int] = {}
    for e in ds.events:
        per_second[int(e["ts"])] = per_second.get(int(e["ts"]), 0) + 1
    peak_rate = max(per_second.values()) if per_second else 0
    capacity = len(stream.processing_ns) / total_proc_s if total_proc_s else float("inf")

    primary = [d.latency_s for eid, d in stream.decisions.items() if eid not in stream.replayed_ids]
    streaming = {
        **stream_eval,
        # Headline latency is the primary path only; DLQ-replayed events are reported separately.
        "latency": latency_stats(primary),
        "dlq_replay_latency_s": exposure.dlq_replay_after_s,
        "processing_ms": {
            "p50": percentile(proc_ms, 50),
            "p95": percentile(proc_ms, 95),
            "p99": percentile(proc_ms, 99),
            "max": proc_ms[-1] if proc_ms else float("nan"),
        },
        "modelled_hop_ms": exposure.stream_hop_ms,
        "in_process_capacity_events_per_s": round(capacity, 0),
        "peak_arrival_events_per_s_in_dataset": peak_rate,
        "dlq": stream.extra,
    }

    # ---- batch scenarios
    batch = {}
    for name, (interval, phase) in BATCH_SCHEDULES.items():
        b = run_batch(ds.events, interval, phase, scoring, history=ds.history)
        batch[name] = {
            **evaluate(b.decisions, ds, exposure),
            "schedule": {"interval_s": interval, "phase_s": phase, "runs": b.extra["runs"]},
            "rejected_unrecovered": dict(b.rejected),
        }

    # Decision parity between pipelines is asserted in tests/test_parity.py, not here.
    return {
        "meta": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "seed": sim.seed,
            "n_events": sim.n_events,
            "n_accounts": sim.n_accounts,
            "fraud_events": streaming["fraud_events"],
            "fraud_incidents": ds.fraud_incidents,
            "malformed_events": len(ds.malformed),
            "release_window_s": exposure.release_window_s,
            "reimbursement_cap_gbp": exposure.reimbursement_cap_gbp,
        },
        "assumptions": ASSUMPTIONS,
        "streaming": streaming,
        "batch": batch,
    }
