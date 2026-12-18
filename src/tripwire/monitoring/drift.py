"""Population stability index (PSI) of live traffic against a deployment baseline.

At training time `reference()` bins each monitored feature (and the model score) on the
test window and stores bin edges + proportions in the manifest. Bins: deciles plus
95/99/99.9 % edges, so mass moving into the tail (where fraud lives) is visible; binary
features get one edge at 0.5.

What PSI is measured *against* is the first `baseline_s` of live traffic the model
scores (`Baseline`), saved next to the model. Measured against the training hour, plain
traffic read as drift (results/phase5.md): the reference hour held 1.8 % attacks, a
different time of day, and a thinner device history than hours of live traffic. So
drift here means "traffic changed since this model went live".

The scorer feeds every scored batch into a `DriftWindow`, which keeps per-minute bin
counts for the last `window_s`. Rule of thumb: < 0.1 stable, 0.1-0.25 moderate, > 0.25
major shift. hour_deviation is not monitored: it moves with the clock by construction.
"""

from __future__ import annotations

import math
from collections import deque
from typing import Any

import numpy as np

DRIFT_FEATURES = (
    "score",
    "amount",
    "is_online",
    "mcc_in_top3",
    "txn_count_10m",
    "distinct_merchants_1h",
    "cards_per_device_24h",
    "is_new_device",
    "amount_zscore",
)
EPS = 1e-4
QUANTILES = (0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95, 0.99, 0.999)


def _weighted_quantiles(x: np.ndarray, w: np.ndarray, qs: tuple[float, ...]) -> np.ndarray:
    order = np.argsort(x, kind="stable")
    cw = np.cumsum(w[order])
    return x[order][np.searchsorted(cw, np.asarray(qs) * cw[-1]).clip(0, len(x) - 1)]


def edges_for(x: np.ndarray, w: np.ndarray) -> list[float]:
    x = np.nan_to_num(x.astype("float64"), nan=-1.0)
    if len(np.unique(x)) <= 2:
        return [0.5]
    return sorted({float(e) for e in _weighted_quantiles(x, w, QUANTILES)})


def histogram(x: np.ndarray, edges: list[float], w: np.ndarray | None = None) -> np.ndarray:
    """Counts per bin; bin i holds edges[i-1] < x <= edges[i]. NaN counts as -1."""
    x = np.nan_to_num(np.asarray(x, dtype="float64"), nan=-1.0)
    idx = np.searchsorted(np.asarray(edges), x, side="left")
    return np.bincount(idx, weights=w, minlength=len(edges) + 1).astype("float64")


def reference(columns: dict[str, np.ndarray], w: np.ndarray) -> dict[str, dict[str, Any]]:
    out = {}
    for name, x in columns.items():
        edges = edges_for(np.asarray(x), w)
        h = histogram(x, edges, w)
        out[name] = {"edges": edges, "props": (h / h.sum()).round(6).tolist()}
    return out


def psi(expected: np.ndarray, actual_counts: np.ndarray) -> float:
    e = np.maximum(np.asarray(expected, dtype="float64"), EPS)
    a = np.maximum(actual_counts / max(actual_counts.sum(), 1.0), EPS)
    return float(np.sum((a - e) * np.log(a / e)))


class DriftWindow:
    """Per-minute bin counts for the last `window_s`, against one model's reference."""

    def __init__(self, ref: dict[str, dict[str, Any]], window_s: int = 600) -> None:
        self.ref = {k: v for k, v in ref.items() if k in DRIFT_FEATURES}
        self.minutes = max(1, math.ceil(window_s / 60))
        self.buckets: deque[tuple[int, dict[str, np.ndarray]]] = deque()

    def add(self, columns: dict[str, np.ndarray], now_s: float) -> None:
        minute = int(now_s // 60)
        if not self.buckets or self.buckets[-1][0] != minute:
            self.buckets.append(
                (minute, {k: np.zeros(len(v["edges"]) + 1) for k, v in self.ref.items()})
            )
        while self.buckets and self.buckets[0][0] <= minute - self.minutes:
            self.buckets.popleft()
        counts = self.buckets[-1][1]
        for k, v in self.ref.items():
            if k in columns:
                counts[k] += histogram(columns[k], v["edges"])

    def psi(self, min_count: int = 1000) -> dict[str, float]:
        out = {}
        for k, v in self.ref.items():
            total = sum(b[1][k] for b in self.buckets) if self.buckets else None
            if total is not None and total.sum() >= min_count:
                out[k] = psi(np.asarray(v["props"]), total)
        return out


class Baseline:
    """Accumulates live bin counts on the training edges; becomes the PSI reference."""

    def __init__(self, ref: dict[str, dict[str, Any]], seconds: float, start_s: float) -> None:
        self.edges = {k: v["edges"] for k, v in ref.items() if k in DRIFT_FEATURES}
        self.counts = {k: np.zeros(len(e) + 1) for k, e in self.edges.items()}
        self.until = start_s + seconds

    def add(self, columns: dict[str, np.ndarray]) -> None:
        for k, e in self.edges.items():
            if k in columns:
                self.counts[k] += histogram(columns[k], e)

    def done(self, now_s: float, min_count: int = 1000) -> bool:
        n = min((c.sum() for c in self.counts.values()), default=0)
        return now_s >= self.until and n >= min_count

    def reference(self) -> dict[str, dict[str, Any]]:
        return {
            k: {"edges": e, "props": (self.counts[k] / self.counts[k].sum()).round(6).tolist()}
            for k, e in self.edges.items()
        }
