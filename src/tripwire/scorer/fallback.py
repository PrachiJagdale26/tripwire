"""Rules-only fallback policy on in-process state (PLAN.md D5).

When the feature store is slow or down, the scorer cannot wait for it and still meet
its 50 ms budget. These rules read only what the scorer itself has seen on its own
consumer stream (every txn, before scoring) and never touch Redis, so injected Redis
latency cannot slow them down. They are deliberately blunt: a short-term net that
catches the loud attacks (card testing, mule rings, known-bad devices), not a model.

State is bounded: per-card and per-device windows are pruned as they are read and
idle entries are swept every minute.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any

MIN, HOUR = 60_000, 3_600_000
VERSION = "rules-v1"


@dataclass
class RuleThresholds:
    block_txns_1m: int = 5  # card testing: many charges on one card in a minute
    block_cards_per_device_1h: int = 5  # mule ring / attacker device across many cards
    review_txns_10m: int = 8
    review_merchants_1h: int = 6
    review_amount: float = 2000.0


@dataclass
class _Card:
    times: deque[int] = field(default_factory=deque)  # last 10 min
    merchants: deque[tuple[int, str]] = field(default_factory=deque)  # last hour


class RuleState:
    def __init__(self, thresholds: RuleThresholds | None = None) -> None:
        self.t = thresholds or RuleThresholds()
        self.cards: dict[str, _Card] = {}
        self.devices: dict[str, dict[str, int]] = {}  # device -> {card: last seen ms}
        self.blocked_devices: dict[str, int] = {}  # device -> blocked at ms (24 h)
        self.last_sweep = 0

    # ---- feeding --------------------------------------------------------------------
    def observe(self, txn: dict[str, Any]) -> None:
        """Every consumed txn, before it is scored (the state is 'before this txn')."""
        now = int(txn["event_ts_ms"])
        c = self.cards.setdefault(txn["card_id"], _Card())
        c.times.append(now)
        c.merchants.append((now, txn["merchant_id"]))
        self.devices.setdefault(txn["device_id"], {})[txn["card_id"]] = now
        if now - self.last_sweep > MIN:
            self.sweep(now)

    def record_block(self, device_id: str, now_ms: int) -> None:
        self.blocked_devices[device_id] = now_ms

    def sweep(self, now_ms: int) -> None:
        self.last_sweep = now_ms
        self.cards = {k: c for k, c in self.cards.items() if c.merchants and
                      c.merchants[-1][0] > now_ms - HOUR}  # fmt: skip
        for dev in list(self.devices):
            cards = {k: t for k, t in self.devices[dev].items() if t > now_ms - HOUR}
            if cards:
                self.devices[dev] = cards
            else:
                del self.devices[dev]
        self.blocked_devices = {
            d: t for d, t in self.blocked_devices.items() if t > now_ms - 24 * HOUR
        }

    # ---- deciding ---------------------------------------------------------------------
    def signals(self, txn: dict[str, Any]) -> dict[str, float]:
        now = int(txn["event_ts_ms"])
        c = self.cards.get(txn["card_id"], _Card())
        while c.times and c.times[0] <= now - 10 * MIN:
            c.times.popleft()
        while c.merchants and c.merchants[0][0] <= now - HOUR:
            c.merchants.popleft()
        dev = self.devices.get(txn["device_id"], {})
        # observe() already counted this txn: exclude it so the state is "before" it
        return {
            "txns_1m": sum(1 for t in c.times if now - MIN < t < now),
            "txns_10m": sum(1 for t in c.times if t < now),
            "merchants_1h": len({m for t, m in c.merchants if t < now}),
            "cards_per_device_1h": sum(
                1 for k, t in dev.items() if k != txn["card_id"] and t > now - HOUR
            ),  # other cards: this one was just recorded by observe()
            "device_blocked": float(txn["device_id"] in self.blocked_devices),
            "amount": float(txn["amount"]),
        }

    def decide(self, txn: dict[str, Any]) -> tuple[str, list[dict[str, Any]]]:
        s, t = self.signals(txn), self.t
        block = [
            ("device_blocked", s["device_blocked"] >= 1),
            ("txns_1m", s["txns_1m"] >= t.block_txns_1m),
            ("cards_per_device_1h", s["cards_per_device_1h"] >= t.block_cards_per_device_1h),
        ]
        review = [
            ("txns_10m", s["txns_10m"] >= t.review_txns_10m),
            ("merchants_1h", s["merchants_1h"] >= t.review_merchants_1h),
            ("amount", s["amount"] >= t.review_amount),
        ]
        for verdict, rules in (("BLOCK", block), ("REVIEW", review)):
            hit = [{"feature": f"rule:{n}", "value": s[n]} for n, fired in rules if fired]
            if hit:
                return verdict, hit
        return "ALLOW", []


RANK = {"ALLOW": 0, "REVIEW": 1, "BLOCK": 2}
