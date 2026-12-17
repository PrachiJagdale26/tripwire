"""Window semantics shared by the online processor (Redis) and the offline backfill
(pure Python), so training and serving compute the same feature definitions.

card velocity   exact sliding windows over the card's last hour: counts and sums for
                1m / 10m / 1h, *including* the current txn.
distinct merch  distinct merchants over the current 10-minute bucket plus the 5 before
                it (online: 6 HyperLogLogs, ~0.8% error; offline: exact sets).
device cards    cards seen on a device since it was last idle for 24h (online: a SET
                whose TTL slides on every add; offline: the same reset rule).
"""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, field

MIN, TEN_MIN, HOUR, DAY = 60_000, 600_000, 3_600_000, 86_400_000
HLL_BUCKET_MS = TEN_MIN
HLL_BUCKETS = 6


def bucket(ts_ms: int) -> int:
    return ts_ms // HLL_BUCKET_MS


def velocity_from_window(ts_ms: int, window: list[tuple[int, float]]) -> dict[str, float | int]:
    """window: (ts, amount) pairs within the last hour up to and including ts."""
    out: dict[str, float | int] = {}
    for name, span in (("1m", MIN), ("10m", TEN_MIN), ("1h", HOUR)):
        amounts = [a for t, a in window if ts_ms - span < t <= ts_ms]
        out[f"txn_count_{name}"] = len(amounts)
        out[f"txn_sum_{name}"] = round(sum(amounts), 2)
    return out


@dataclass
class OfflineWindows:
    """Replays txns in time order and returns the same features as the online path."""

    txns: dict[str, deque[tuple[int, float]]] = field(default_factory=lambda: defaultdict(deque))
    merch: dict[str, dict[int, set[str]]] = field(default_factory=lambda: defaultdict(dict))
    dev_cards: dict[str, set[str]] = field(default_factory=lambda: defaultdict(set))
    dev_last: dict[str, int] = field(default_factory=dict)

    def update(
        self, card: str, device: str, merchant: str, ts: int, amount: float
    ) -> tuple[dict[str, float | int], int]:
        q = self.txns[card]
        q.append((ts, amount))
        while q and q[0][0] <= ts - HOUR:
            q.popleft()
        vel = velocity_from_window(ts, list(q))
        b = bucket(ts)
        buckets = self.merch[card]
        buckets.setdefault(b, set()).add(merchant)
        for old in [k for k in buckets if k <= b - HLL_BUCKETS]:
            del buckets[old]
        vel["distinct_merchants_1h"] = len(
            set().union(*(buckets.get(b - i, set()) for i in range(HLL_BUCKETS)))
        )
        if ts - self.dev_last.get(device, ts) >= DAY:
            self.dev_cards[device] = set()
        self.dev_cards[device].add(card)
        self.dev_last[device] = ts
        return vel, len(self.dev_cards[device])
