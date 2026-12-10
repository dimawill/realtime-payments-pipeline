"""Payment events: validation, repair, and a seeded synthetic generator.

Everything generated here is synthetic. The ground-truth fraud label is kept in a
separate mapping and is never part of the event the pipelines see.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass, field

from .config import DAY_S, SimConfig


class ValidationError(Exception):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True, slots=True)
class PaymentEvent:
    event_id: str
    ts: float  # simulated seconds since start of day
    account_id: str
    payee_id: str
    amount_gbp: float
    channel: str


def _req_str(raw: dict, key: str) -> str:
    v = raw.get(key)
    if not isinstance(v, str) or not v.strip():
        raise ValidationError(f"missing_{key}")
    return v


def parse_event(raw: dict) -> PaymentEvent:
    """Validate a raw dict. Raises ValidationError with a stable machine-readable reason."""
    event_id = _req_str(raw, "event_id")
    account_id = _req_str(raw, "account_id")
    payee_id = _req_str(raw, "payee_id")
    ts = raw.get("ts")
    if isinstance(ts, bool) or not isinstance(ts, (int, float)) or math.isnan(ts):
        raise ValidationError("bad_timestamp")
    amount = raw.get("amount_gbp")
    if isinstance(amount, bool) or not isinstance(amount, (int, float)):
        raise ValidationError("amount_not_numeric")
    if math.isnan(amount) or amount <= 0:
        raise ValidationError("amount_non_positive")
    return PaymentEvent(event_id, float(ts), account_id, payee_id, float(amount), str(raw.get("channel", "")))


def repair_event(raw: dict, reason: str) -> dict | None:
    """Return a repaired copy if the failure is mechanically fixable, else None."""
    if reason == "amount_not_numeric" and isinstance(raw.get("amount_gbp"), str):
        cleaned = raw["amount_gbp"].replace("£", "").replace(",", "").strip()
        try:
            value = float(cleaned)
        except ValueError:
            return None
        if value > 0 and not math.isnan(value):
            fixed = dict(raw)
            fixed["amount_gbp"] = value
            return fixed
    return None


@dataclass
class Dataset:
    events: list[dict]                       # raw, ts-ordered, some deliberately malformed
    labels: dict[str, bool]                  # event_id -> is_fraud (ground truth)
    fraud_incidents: int = 0
    malformed: dict[str, str] = field(default_factory=dict)  # event_id -> how it was corrupted
    # Prior legitimate history used to warm-start the scorer, as any real firm would have.
    history: list[PaymentEvent] = field(default_factory=list)


_HOUR_WEIGHTS = [1, 1, 1, 1, 1, 2, 4, 6, 8, 9, 9, 9, 9, 9, 9, 9, 9, 9, 8, 7, 6, 4, 3, 2]


def generate(cfg: SimConfig) -> Dataset:
    rng = random.Random(cfg.seed)

    accounts = []
    for i in range(cfg.n_accounts):
        accounts.append(
            {
                "id": f"acc_{i:04d}",
                "base": rng.lognormvariate(4.5, 0.5),  # median ~ GBP 90
                "payees": [f"a{i:04d}_p{j}" for j in range(rng.randint(3, 10))],
            }
        )

    history: list[PaymentEvent] = []
    for acct in accounts:
        for h in range(30):
            history.append(
                PaymentEvent(
                    f"hist_{acct['id']}_{h}",
                    -1.0,
                    acct["id"],
                    rng.choice(acct["payees"]),
                    round(max(acct["base"] * rng.lognormvariate(0, 0.45), 1.0), 2),
                    "faster_payments",
                )
            )

    counter = 0

    def next_id() -> str:
        nonlocal counter
        counter += 1
        return f"evt_{counter:07d}"

    def pick_ts() -> float:
        hour = rng.choices(range(24), weights=_HOUR_WEIGHTS)[0]
        return hour * 3600 + rng.random() * 3600

    events: list[dict] = []
    labels: dict[str, bool] = {}

    def add(ts: float, acct: dict, payee: str, amount: float, fraud: bool) -> None:
        eid = next_id()
        events.append(
            {
                "event_id": eid,
                "ts": round(ts, 3),
                "account_id": acct["id"],
                "payee_id": payee,
                "amount_gbp": round(max(amount, 1.0), 2),
                "channel": rng.choices(["faster_payments", "chaps", "bacs"], weights=[90, 3, 7])[0],
            }
        )
        labels[eid] = fraud

    # ---- planted fraud incidents -------------------------------------------------
    fraud_target = round(cfg.n_events * cfg.fraud_rate)
    fraud_events = 0
    incidents = 0
    ext = 0
    while fraud_events < fraud_target:
        acct = rng.choice(accounts)
        kind = rng.choices(["takeover", "burst", "night", "subtle"], weights=[35, 20, 25, 20])[0]
        incidents += 1
        if kind == "takeover":
            ext += 1
            add(pick_ts(), acct, f"ext_{ext:06d}", acct["base"] * rng.uniform(12, 20), True)
            fraud_events += 1
        elif kind == "burst":
            start = pick_ts()
            for offset in (0, 25, 55, 85):
                ext += 1
                add(start + offset + rng.random() * 5, acct, f"ext_{ext:06d}", acct["base"] * rng.uniform(5, 8), True)
                fraud_events += 1
        elif kind == "night":
            ext += 1
            add(rng.uniform(0, 5 * 3600), acct, f"ext_{ext:06d}", acct["base"] * rng.uniform(5, 9), True)
            fraud_events += 1
        else:  # subtle: deliberately below the scorer's thresholds, so some fraud is missed
            ext += 1
            add(rng.random() * DAY_S, acct, f"ext_{ext:06d}", acct["base"] * rng.uniform(2.5, 3.5), True)
            fraud_events += 1

    # ---- legitimate traffic ------------------------------------------------------
    new_payee = 0
    for _ in range(cfg.n_events - fraud_events):
        acct = rng.choice(accounts)
        if rng.random() < 0.03:
            new_payee += 1
            payee = f"{acct['id']}_new{new_payee}"
        else:
            payee = rng.choice(acct["payees"])
        add(pick_ts(), acct, payee, acct["base"] * rng.lognormvariate(0, 0.45), False)

    events.sort(key=lambda e: (e["ts"], e["event_id"]))

    # ---- corrupt a few legit events so the DLQ has something real to do ----------
    malformed: dict[str, str] = {}
    for e in events:
        if labels[e["event_id"]] or rng.random() >= cfg.malformed_rate:
            continue
        roll = rng.random()
        if roll < 0.5:
            e["amount_gbp"] = f"{e['amount_gbp']:.2f}"  # repairable: numeric string
            malformed[e["event_id"]] = "amount_not_numeric"
        elif roll < 0.75:
            del e["account_id"]  # unrepairable
            malformed[e["event_id"]] = "missing_account_id"
        else:
            e["amount_gbp"] = -abs(float(e["amount_gbp"]))  # unrepairable
            malformed[e["event_id"]] = "amount_non_positive"

    return Dataset(
        events=events, labels=labels, fraud_incidents=incidents, malformed=malformed, history=history
    )
