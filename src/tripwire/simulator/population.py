"""Seeded synthetic cardholders and merchants, stored as numpy arrays.

Every card has a stable behavioural profile: home city, 1–2 devices, an IP, a
lognormal amount distribution, three preferred MCCs, an active-hours window and an
activity weight. Normal transactions are sampled from these profiles, vectorised,
so the same code serves the live stream (tens of events per tick) and the backfill
(millions of events).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import numpy as np

# code, amount multiplier, online-only
MCCS: list[tuple[int, float, bool]] = [
    (5411, 1.0, False),  # grocery
    (5541, 1.2, False),  # fuel
    (5812, 1.6, False),  # restaurants
    (5814, 0.35, False),  # fast food / coffee
    (5942, 0.8, False),  # books
    (4121, 0.7, False),  # rideshare
    (4899, 0.5, True),  # streaming / subscriptions
    (5732, 4.0, False),  # electronics
    (5947, 2.0, True),  # gift cards
    (4511, 8.0, True),  # airlines
    (5912, 0.9, False),  # pharmacy
    (5719, 2.0, False),  # home goods
    (5999, 0.6, True),  # misc online retail
    (4829, 3.0, True),  # money transfer
]
MCC_CODES = np.array([m[0] for m in MCCS])
MCC_MULT = np.array([m[1] for m in MCCS])
MCC_ONLINE = np.array([m[2] for m in MCCS])
MCC_INDEX = {code: i for i, code in enumerate(MCC_CODES)}
# Everyday MCCs normal cardholders prefer (not gift cards, airlines or transfers).
EVERYDAY = np.array(
    [MCC_INDEX[c] for c in (5411, 5541, 5812, 5814, 5942, 4121, 4899, 5912, 5719, 5999)]
)

CITIES = np.array(
    [  # lat, lon
        [40.71, -74.01],
        [34.05, -118.24],
        [41.88, -87.63],
        [29.76, -95.37],
        [47.61, -122.33],
        [25.76, -80.19],
        [39.74, -104.99],
        [42.36, -71.06],
    ]
)


@dataclass
class Population:
    seed: int
    n_cards: int
    city: np.ndarray
    home: np.ndarray  # (n, 2)
    n_devices: np.ndarray
    amt_mu: np.ndarray
    amt_sigma: np.ndarray
    pref_mcc: np.ndarray  # (n, 3) indices into MCCS
    pref_w: np.ndarray  # (n, 3)
    hour_center: np.ndarray
    hour_spread: np.ndarray
    activity: np.ndarray
    merchant_mcc: np.ndarray  # (n_merchants,) mcc index
    merchant_city: np.ndarray
    pool_offsets: np.ndarray  # (n_cities * n_mccs + 1,) into merchant order
    pool_order: np.ndarray
    new_device_rate: float = 0.0  # share of normal txns from a one-off device

    @classmethod
    def build(
        cls, seed: int, n_cards: int, n_merchants: int, new_device_rate: float = 0.0
    ) -> Population:
        rng = np.random.default_rng(seed)
        n_mcc, n_city = len(MCCS), len(CITIES)
        city = rng.integers(0, n_city, n_cards)
        home = CITIES[city] + rng.normal(0, 0.05, (n_cards, 2))
        pref = np.stack([rng.choice(EVERYDAY, 3, replace=False) for _ in range(min(n_cards, 4096))])
        pref_mcc = pref[rng.integers(0, len(pref), n_cards)]  # reuse 4096 combos: fast build
        pref_w = rng.dirichlet([3, 2, 1], n_cards)
        m_mcc = rng.integers(0, n_mcc, n_merchants)
        m_city = rng.integers(0, n_city, n_merchants)
        key = m_city * n_mcc + m_mcc
        order = np.argsort(key, kind="stable")
        offsets = np.searchsorted(key[order], np.arange(n_city * n_mcc + 1))
        return cls(
            seed=seed,
            n_cards=n_cards,
            city=city,
            home=home,
            n_devices=rng.integers(1, 3, n_cards),
            amt_mu=rng.normal(3.0, 0.5, n_cards),
            amt_sigma=rng.uniform(0.3, 0.8, n_cards),
            pref_mcc=pref_mcc,
            pref_w=pref_w,
            hour_center=(rng.normal(14, 3, n_cards)) % 24,
            hour_spread=rng.uniform(2, 5, n_cards),
            activity=rng.lognormal(0, 0.5, n_cards),
            merchant_mcc=m_mcc,
            merchant_city=m_city,
            pool_offsets=offsets,
            pool_order=order,
            new_device_rate=new_device_rate,
        )

    # ---- identifiers -------------------------------------------------------------
    @staticmethod
    def card_id(i: np.ndarray | int) -> np.ndarray:
        return np.char.add("c", np.char.zfill(np.asarray(i).astype(str), 7))

    @staticmethod
    def account_id(i: np.ndarray) -> np.ndarray:
        acct = np.asarray(i) - (np.asarray(i) % 10 == 9)  # every 10th card shares an account
        return np.char.add("a", np.char.zfill(acct.astype(str), 7))

    @staticmethod
    def device_id(i: np.ndarray, slot: np.ndarray) -> np.ndarray:
        """Slots 0-1: the card's own devices. Slot >= 2: a one-off device (new phone,
        new browser, a partner's laptop), unique to that slot value."""
        i, slot = np.asarray(i), np.asarray(slot)
        own = np.char.add("d", np.char.zfill((i * 2 + np.minimum(slot, 1)).astype(str), 8))
        fresh = np.char.add("dn", np.char.zfill(slot.astype(str), 13))
        return np.where(slot >= 2, fresh, own)

    @staticmethod
    def ip(i: np.ndarray) -> np.ndarray:
        i = np.asarray(i)
        parts = [np.full(i.shape, "10"), (i >> 16) & 255, (i >> 8) & 255, i & 255]
        out = parts[0]
        for p in parts[1:]:
            out = np.char.add(np.char.add(out, "."), np.asarray(p).astype(str))
        return out

    @staticmethod
    def merchant_id(m: np.ndarray) -> np.ndarray:
        return np.char.add("m", np.char.zfill(np.asarray(m).astype(str), 6))

    # ---- sampling ----------------------------------------------------------------
    def hour_weights(self, hour: float) -> np.ndarray:
        d = np.abs(hour - self.hour_center) % 24
        d = np.minimum(d, 24 - d)
        return self.activity * np.exp(-0.5 * (d / self.hour_spread) ** 2)

    def pick_merchants(
        self, rng: np.random.Generator, city: np.ndarray, mcc: np.ndarray
    ) -> np.ndarray:
        key = city * len(MCCS) + mcc
        lo, hi = self.pool_offsets[key], self.pool_offsets[key + 1]
        pos = lo + (rng.random(len(key)) * np.maximum(hi - lo, 1)).astype(int)
        return self.pool_order[np.minimum(pos, len(self.pool_order) - 1)]

    def normal_events(
        self, rng: np.random.Generator, cards: np.ndarray, ts_ms: np.ndarray
    ) -> dict[str, np.ndarray]:
        """Vectorised normal transactions for the given card indices and times."""
        n = len(cards)
        u = rng.random(n)
        cum = np.cumsum(self.pref_w[cards], axis=1)
        which = (u[:, None] > cum).sum(axis=1).clip(0, 2)
        mcc = self.pref_mcc[cards, which]
        explore = rng.random(n) < 0.08  # occasional purchase outside the usual MCCs
        mcc = np.where(explore, rng.integers(0, len(MCCS), n), mcc)
        merchant = self.pick_merchants(rng, self.city[cards], mcc)
        amount = np.exp(self.amt_mu[cards] + self.amt_sigma[cards] * rng.standard_normal(n))
        amount = np.round(np.maximum(amount * MCC_MULT[mcc], 0.5), 2)
        slot = np.where((self.n_devices[cards] > 1) & (rng.random(n) < 0.25), 1, 0)
        # Legitimate device churn: without it "new device" alone would flag fraud perfectly.
        fresh = rng.random(n) < self.new_device_rate
        slot = np.where(fresh, rng.integers(2, 10**12, n), slot)
        loc = self.home[cards] + rng.normal(0, 0.02, (n, 2))
        return {
            "card_idx": cards,
            "ts_ms": ts_ms,
            "mcc_idx": mcc,
            "merchant": merchant,
            "amount": amount,
            "device_slot": slot,
            "lat": loc[:, 0],
            "lon": loc[:, 1],
        }

    def to_records(
        self,
        ev: dict[str, np.ndarray],
        txn_ids: np.ndarray,
        overrides: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Turn vectorised columns into Kafka-ready dicts."""
        cards = ev["card_idx"]
        cols = {
            "txn_id": txn_ids,
            "event_ts_ms": ev["ts_ms"].astype(np.int64),
            "card_id": self.card_id(cards),
            "account_id": self.account_id(cards),
            "device_id": ev.get("device_id", self.device_id(cards, ev["device_slot"])),
            "ip": ev.get("ip", self.ip(cards)),
            "merchant_id": self.merchant_id(ev["merchant"]),
            "mcc": MCC_CODES[ev["mcc_idx"]],
            "amount": ev["amount"],
            "lat": np.round(ev["lat"], 4),
            "lon": np.round(ev["lon"], 4),
            "channel": np.where(MCC_ONLINE[ev["mcc_idx"]], "online", "pos"),
        }
        keys = list(cols)
        lists = [cols[k].tolist() for k in keys]
        out = [dict(zip(keys, row, strict=True)) for row in zip(*lists, strict=True)]
        if overrides:
            for r in out:
                r.update(overrides)
        return out


def txn_ids(rng: np.random.Generator, n: int, prefix: str = "t") -> np.ndarray:
    hi = rng.integers(0, 2**62, n, dtype=np.int64)
    return np.char.add(prefix, np.char.zfill(np.char.mod("%x", hi), 16))
