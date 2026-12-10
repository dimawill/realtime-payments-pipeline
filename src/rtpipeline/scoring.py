"""Stateful rule-based fraud scorer, shared by BOTH pipelines.

Using one scorer in both pipelines is deliberate: it isolates the variable under test.
Decisions are identical; only *when* they arrive differs. The scorer never sees the
ground-truth label (it is not on PaymentEvent).
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass

from .config import ScoringConfig
from .events import PaymentEvent


@dataclass(frozen=True, slots=True)
class Score:
    points: int
    flagged: bool
    reasons: tuple[str, ...]


class _AccountState:
    __slots__ = ("n", "mean", "payees", "recent")

    def __init__(self) -> None:
        self.n = 0
        self.mean = 0.0
        self.payees: set[str] = set()
        self.recent: deque[float] = deque()


class FraudScorer:
    def __init__(self, cfg: ScoringConfig | None = None):
        self.cfg = cfg or ScoringConfig()
        self._state: dict[str, _AccountState] = {}

    def warm_start(self, history: list[PaymentEvent]) -> None:
        """Load prior legitimate history into account state without scoring it."""
        for ev in history:
            st = self._state.get(ev.account_id)
            if st is None:
                st = self._state[ev.account_id] = _AccountState()
            st.n += 1
            st.mean += (ev.amount_gbp - st.mean) / st.n
            st.payees.add(ev.payee_id)

    def score(self, ev: PaymentEvent) -> Score:
        c = self.cfg
        st = self._state.get(ev.account_id)
        if st is None:
            st = self._state[ev.account_id] = _AccountState()

        points = 0
        reasons: list[str] = []

        if st.n >= c.min_history and ev.payee_id not in st.payees:
            points += c.w_new_payee
            reasons.append("new_payee")

        if st.n >= c.min_history and st.mean > 0:
            ratio = ev.amount_gbp / st.mean
            if ratio >= c.large_multiple:
                points += c.w_large
                reasons.append("large_amount")
                if ratio >= c.very_large_multiple:
                    points += c.w_very_large
                    reasons.append("very_large_amount")

        while st.recent and ev.ts - st.recent[0] > c.velocity_window_s:
            st.recent.popleft()
        if len(st.recent) + 1 >= c.velocity_count:
            points += c.w_velocity
            reasons.append("velocity")

        if (ev.ts % 86_400.0) < 6 * 3600:
            points += c.w_night
            reasons.append("night_hours")

        # Update state AFTER scoring so an event never scores against itself.
        st.n += 1
        st.mean += (ev.amount_gbp - st.mean) / st.n
        st.payees.add(ev.payee_id)
        st.recent.append(ev.ts)

        return Score(points, points >= c.flag_threshold, tuple(reasons))
