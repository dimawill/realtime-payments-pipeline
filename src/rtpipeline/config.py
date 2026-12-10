"""All tunable assumptions live here so the benchmark is reproducible and auditable."""

from __future__ import annotations

from dataclasses import dataclass

DAY_S = 86_400.0


@dataclass(frozen=True)
class SimConfig:
    """Synthetic dataset shape. Every value is illustrative, not drawn from a real firm."""

    seed: int = 42
    n_accounts: int = 400
    n_events: int = 50_000
    fraud_rate: float = 0.01        # share of events that are planted fraud
    malformed_rate: float = 0.004   # share of legit events corrupted to exercise the DLQ
    partitions: int = 4


@dataclass(frozen=True)
class ScoringConfig:
    """Rule weights in integer points so threshold comparisons are exact."""

    flag_threshold: int = 60
    w_new_payee: int = 25
    w_large: int = 30            # amount >= large_multiple x account mean
    w_very_large: int = 20       # amount >= very_large_multiple x account mean (additive)
    w_velocity: int = 30         # >= velocity_count payments inside velocity_window_s
    w_night: int = 15            # 00:00-05:59 simulated time
    large_multiple: float = 4.0
    very_large_multiple: float = 10.0
    min_history: int = 5
    velocity_window_s: float = 300.0
    velocity_count: int = 3


@dataclass(frozen=True)
class ExposureConfig:
    """How a flag turns into prevented or unprevented loss."""

    # A payment can only be stopped if the decision lands before release.
    release_window_s: float = 2.0
    # PSR cap per claim for Faster Payments / CHAPS APP fraud (in force 7 Oct 2024).
    reimbursement_cap_gbp: float = 85_000.0
    # MODELLED network hop between broker and consumer. Not measured here.
    stream_hop_ms: float = 5.0
    # How long after the fact an operator replays the DLQ in the demo.
    dlq_replay_after_s: float = 3_600.0


# name -> (interval_s, phase_s). Run times are phase + k*interval for k >= 1.
BATCH_SCHEDULES: dict[str, tuple[float, float]] = {
    "hourly": (3_600.0, 0.0),
    "every_4h": (14_400.0, 0.0),
    "nightly_0200": (DAY_S, 7_200.0),  # one run at 02:00 the following day
}
