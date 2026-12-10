"""The two pipelines under comparison.

Batch:   events land in a store; a scheduled job scores everything since the last run.
Stream:  events are consumed from the broker and scored one at a time on arrival.

Both use the same parser and the same FraudScorer.

What is MEASURED vs MODELLED (also written into results.json):
  measured : per-event processing time in the streaming consumer (perf_counter_ns);
             compute time of each batch run.
  modelled : the batch schedule (wait until the next run), the broker-to-consumer
             network hop, the DLQ replay delay, and the assumption that the consumer
             keeps up with arrival rate (checked separately as capacity headroom).
"""

from __future__ import annotations

import bisect
import time
from collections import Counter
from dataclasses import dataclass, field

from .broker import Broker, Consumer
from .config import ExposureConfig, ScoringConfig, SimConfig
from .events import PaymentEvent, ValidationError, parse_event, repair_event
from .scoring import FraudScorer


@dataclass(frozen=True, slots=True)
class Decision:
    event_id: str
    latency_s: float   # event time -> decision available
    flagged: bool
    points: int


@dataclass
class PipelineResult:
    decisions: dict[str, Decision] = field(default_factory=dict)
    rejected: Counter = field(default_factory=Counter)        # reason -> count (not recovered)
    processing_ns: list[int] = field(default_factory=list)    # stream only
    replayed_ids: set[str] = field(default_factory=set)       # stream only: recovered via DLQ replay
    extra: dict = field(default_factory=dict)


# ----------------------------------------------------------------------------- batch
def run_batch(
    raw_events: list[dict],
    interval_s: float,
    phase_s: float,
    scoring: ScoringConfig | None = None,
    history: list[PaymentEvent] | None = None,
) -> PipelineResult:
    """Score events at scheduled run times. Run times are phase + k*interval, k >= 1.

    An event is picked up by the first run strictly after its timestamp.
    Latency = (run time - event time) + measured compute time of that run.
    """
    scorer = FraudScorer(scoring)
    scorer.warm_start(history or [])
    result = PipelineResult()
    max_ts = max((e["ts"] for e in raw_events if isinstance(e.get("ts"), (int, float))), default=0.0)

    run_times: list[float] = []
    k = 1
    while True:
        t = phase_s + k * interval_s
        run_times.append(t)
        if t > max_ts:
            break
        k += 1

    buckets: dict[int, list[dict]] = {}
    for raw in raw_events:
        ts = raw.get("ts")
        idx = bisect.bisect_right(run_times, ts) if isinstance(ts, (int, float)) else len(run_times) - 1
        buckets.setdefault(min(idx, len(run_times) - 1), []).append(raw)

    for idx in sorted(buckets):
        t0 = time.perf_counter()
        parsed = []
        for raw in buckets[idx]:
            try:
                parsed.append(parse_event(raw))
            except ValidationError as err:
                result.rejected[err.reason] += 1  # batch jobs typically drop/reject with a log line
        parsed.sort(key=lambda e: (e.ts, e.event_id))
        scored = [(ev, scorer.score(ev)) for ev in parsed]
        compute_s = time.perf_counter() - t0
        for ev, sc in scored:
            result.decisions[ev.event_id] = Decision(
                ev.event_id, run_times[idx] - ev.ts + compute_s, sc.flagged, sc.points
            )
    result.extra = {"runs": len(buckets)}
    return result


# --------------------------------------------------------------------------- stream
def run_stream(
    raw_events: list[dict],
    sim: SimConfig,
    exposure: ExposureConfig,
    scoring: ScoringConfig | None = None,
    replay_dlq: bool = True,
    history: list[PaymentEvent] | None = None,
) -> PipelineResult:
    broker = Broker(sim.partitions)
    for raw in raw_events:  # producer side: key by account so per-account order is preserved
        key = raw.get("account_id") or raw.get("event_id") or ""
        broker.produce("payments", key, raw)

    scorer = FraudScorer(scoring)
    scorer.warm_start(history or [])
    result = PipelineResult()
    hop_s =exposure.stream_hop_ms / 1000.0
    consumer = Consumer(broker, "payments")

    while True:
        records = consumer.poll(500)
        if not records:
            break
        for rec in records:
            t0 = time.perf_counter_ns()
            try:
                ev = parse_event(rec.value)
            except ValidationError as err:
                broker.produce("payments.dlq", rec.key, {"reason": err.reason, "original": rec.value})
                continue
            sc = scorer.score(ev)
            elapsed = time.perf_counter_ns() - t0
            result.processing_ns.append(elapsed)
            result.decisions[ev.event_id] = Decision(ev.event_id, elapsed / 1e9 + hop_s, sc.flagged, sc.points)

    dlq_total = sum(broker.end_offsets("payments.dlq"))
    result.extra = {"dlq_total": dlq_total, "consumer_lag_end": consumer.lag()}

    dlq_reasons: Counter = Counter()
    replayed = 0
    still_dead: Counter = Counter()
    if dlq_total:
        dlq_consumer = Consumer(broker, "payments.dlq")
        while True:
            records = dlq_consumer.poll(500)
            if not records:
                break
            for rec in records:
                reason = rec.value["reason"]
                dlq_reasons[reason] += 1
                fixed = repair_event(rec.value["original"], reason) if replay_dlq else None
                if fixed is None:
                    still_dead[reason] += 1
                    continue
                t0 = time.perf_counter_ns()
                ev = parse_event(fixed)
                sc = scorer.score(ev)  # note: late arrival, so it scores against newer state
                elapsed = time.perf_counter_ns() - t0
                replayed += 1
                result.replayed_ids.add(ev.event_id)
                result.decisions[ev.event_id] = Decision(
                    ev.event_id, exposure.dlq_replay_after_s + elapsed / 1e9 + hop_s, sc.flagged, sc.points
                )
    result.rejected = still_dead
    result.extra.update(
        {"dlq_by_reason": dict(dlq_reasons), "dlq_replayed": replayed, "dlq_unrecovered": dict(still_dead)}
    )
    return result
