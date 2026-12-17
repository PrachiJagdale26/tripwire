"""Attack campaigns. Each one is aimed at a specific detector:

card_testing      many tiny online charges across many merchants, a few attacker
                  devices           -> txn_count_1m/10m, distinct_merchants_1h
account_takeover  an existing card on a NEW device, in another city, buying high-value
                  goods at odd hours -> is_new_device, amount_zscore, hour_deviation
mule_ring         many cards funnelled through a handful of shared devices into
                  money transfers   -> cards_per_device_24h, compromised-device Bloom
adaptive          starts mid-size; each time its block rate crosses a threshold it
                  lowers amounts, slows down and spreads across more merchants
                                    -> forces drift detection and retraining (Phase 5)
"""

from __future__ import annotations

import itertools
from collections import deque
from dataclasses import dataclass, field
from typing import Any

import numpy as np

from tripwire.common.config import AttackParams
from tripwire.simulator.population import (
    CITIES,
    MCC_INDEX,
    MCC_ONLINE,
    Population,
    txn_ids,
)

ATTACK_TYPES = ("card_testing", "account_takeover", "mule_ring", "adaptive")
ONLINE_MCCS = np.flatnonzero(MCC_ONLINE)
SHOPPING_ONLINE = np.setdiff1d(ONLINE_MCCS, [MCC_INDEX[4829]])  # online, excluding transfers
_counter = itertools.count(1)


@dataclass
class AdaptivePolicy:
    """Pure adaptation logic: feed it decisions on the attacker's own txns."""

    amount_scale: float = 1.0
    rate_scale: float = 1.0
    merchant_spread: int = 30
    level: int = 0
    window: deque[bool] = field(default_factory=lambda: deque(maxlen=50))
    block_threshold: float = 0.3
    min_observations: int = 20

    def observe(self, blocked: bool) -> bool:
        """Record one decision; return True if the attacker adapted."""
        self.window.append(blocked)
        if len(self.window) < self.min_observations:
            return False
        if sum(self.window) / len(self.window) <= self.block_threshold or self.level >= 6:
            return False
        self.level += 1
        self.amount_scale = max(0.05, self.amount_scale * 0.6)
        self.rate_scale = max(0.15, self.rate_scale * 0.7)
        self.merchant_spread = min(2000, self.merchant_spread * 2)
        self.window.clear()
        return True


@dataclass
class Campaign:
    attack_type: str
    params: AttackParams
    start_ms: int
    pop: Population
    rng: np.random.Generator
    campaign_id: str = ""
    victims: np.ndarray = field(default_factory=lambda: np.empty(0, dtype=int))
    devices: np.ndarray = field(default_factory=lambda: np.empty(0, dtype=str))
    policy: AdaptivePolicy | None = None
    stopped: bool = False
    sent: int = 0

    def __post_init__(self) -> None:
        self.campaign_id = self.campaign_id or f"{self.attack_type}-{next(_counter):04d}"
        p = self.params
        self.victims = self.rng.choice(self.pop.n_cards, p.n_cards, replace=False)
        self.devices = np.char.add(
            f"dx{self.campaign_id[-4:]}-", np.arange(max(p.n_devices, 1)).astype(str)
        )
        city = self.rng.integers(0, len(CITIES))
        self.attacker_loc = CITIES[city]
        self.attacker_ip = f"203.0.{city}.{self.rng.integers(1, 255)}"
        self.merchants = self.rng.choice(len(self.pop.merchant_mcc), 400, replace=False)
        if self.attack_type == "adaptive":
            self.policy = AdaptivePolicy()

    @property
    def end_ms(self) -> int:
        return self.start_ms + int(self.params.duration_s * 1000)

    def active(self, now_ms: int) -> bool:
        return not self.stopped and self.start_ms <= now_ms < self.end_ms

    def rate(self) -> float:
        scale = self.policy.rate_scale if self.policy else 1.0
        return self.params.rate_per_s * scale

    def generate(self, now_ms: int, dt_s: float) -> list[dict[str, Any]]:
        if not self.active(now_ms):
            return []
        n = int(self.rng.poisson(self.rate() * dt_s))
        if n == 0:
            return []
        ts = now_ms - (self.rng.random(n) * dt_s * 1000).astype(np.int64)
        recs = getattr(self, f"_{self.attack_type}")(n, ts)
        self.sent += len(recs)
        return recs

    # ---- per-type generators ------------------------------------------------------
    def _online_merchants(self, n: int, spread: int) -> tuple[np.ndarray, np.ndarray]:
        mcc = self.rng.choice(SHOPPING_ONLINE, n)
        m = self.pop.pick_merchants(self.rng, self.rng.integers(0, len(CITIES), n), mcc)
        if spread < 400:  # adaptive spreads over more merchants as it evolves
            m = self.merchants[self.rng.integers(0, spread, n)]
            mcc = self.pop.merchant_mcc[m]
        return m, mcc

    def _base(
        self,
        cards: np.ndarray,
        ts: np.ndarray,
        mcc: np.ndarray,
        merchant: np.ndarray,
        amount: np.ndarray,
        device: np.ndarray,
        loc: np.ndarray,
        ip: np.ndarray | None = None,
    ) -> list[dict[str, Any]]:
        n = len(cards)
        ev = {
            "card_idx": cards,
            "ts_ms": ts,
            "mcc_idx": mcc,
            "merchant": merchant,
            "amount": np.round(np.maximum(amount, 0.5), 2),
            "device_slot": np.zeros(n, int),
            "device_id": device,
            "lat": loc[:, 0],
            "lon": loc[:, 1],
            "ip": ip if ip is not None else np.full(n, self.attacker_ip),
        }
        return self.pop.to_records(ev, txn_ids(self.rng, n, prefix="t"))

    def _attacker_loc(self, n: int) -> np.ndarray:
        return self.attacker_loc + self.rng.normal(0, 0.02, (n, 2))

    def _card_testing(self, n: int, ts: np.ndarray) -> list[dict[str, Any]]:
        cards = self.victims[self.rng.integers(0, len(self.victims), n)]
        merchant, mcc = self._online_merchants(n, 400)
        amount = self.rng.uniform(0.5, 3.0, n)
        dev = self.devices[self.rng.integers(0, len(self.devices), n)]
        return self._base(cards, ts, mcc, merchant, amount, dev, self._attacker_loc(n))

    def _account_takeover(self, n: int, ts: np.ndarray) -> list[dict[str, Any]]:
        cards = self.victims[self.rng.integers(0, len(self.victims), n)]
        mcc = self.rng.choice([MCC_INDEX[5732], MCC_INDEX[5947], MCC_INDEX[4511]], n)
        far_city = (self.pop.city[cards] + self.rng.integers(1, len(CITIES), n)) % len(CITIES)
        merchant = self.pop.pick_merchants(self.rng, far_city, mcc)
        base = np.exp(self.pop.amt_mu[cards])
        amount = base * self.rng.uniform(8, 25, n)
        # one fresh device per victim card: new to that card
        dev = np.char.add("dato-", self.pop.card_id(cards))
        loc = CITIES[far_city] + self.rng.normal(0, 0.03, (n, 2))
        ip = np.char.add("198.51.100.", (cards % 250 + 1).astype(str))
        return self._base(cards, ts, mcc, merchant, amount, dev, loc, ip)

    def _mule_ring(self, n: int, ts: np.ndarray) -> list[dict[str, Any]]:
        cards = self.victims[self.rng.integers(0, len(self.victims), n)]
        mcc = np.full(n, MCC_INDEX[4829])
        merchant = self.pop.pick_merchants(self.rng, self.rng.integers(0, len(CITIES), n), mcc)
        amount = self.rng.uniform(150, 600, n)
        dev = self.devices[self.rng.integers(0, len(self.devices), n)]
        return self._base(cards, ts, mcc, merchant, amount, dev, self._attacker_loc(n))

    def _adaptive(self, n: int, ts: np.ndarray) -> list[dict[str, Any]]:
        assert self.policy is not None
        cards = self.victims[self.rng.integers(0, len(self.victims), n)]
        merchant, mcc = self._online_merchants(n, self.policy.merchant_spread)
        amount = self.rng.uniform(25, 90, n) * self.policy.amount_scale
        dev = self.devices[self.rng.integers(0, len(self.devices), n)]
        return self._base(cards, ts, mcc, merchant, amount, dev, self._attacker_loc(n))

    def summary(self, now_ms: int) -> dict[str, Any]:
        out: dict[str, Any] = {
            "campaign_id": self.campaign_id,
            "attack_type": self.attack_type,
            "active": self.active(now_ms),
            "sent": self.sent,
            "params": self.params.model_dump(),
            "remaining_s": max(0, (self.end_ms - now_ms) / 1000),
        }
        if self.policy:
            out["adaptive"] = {
                "level": self.policy.level,
                "amount_scale": self.policy.amount_scale,
                "rate_scale": self.policy.rate_scale,
            }
        return out
