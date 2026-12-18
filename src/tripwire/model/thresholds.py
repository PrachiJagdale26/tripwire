"""Pick review/block thresholds that maximise dollars saved under analyst capacity."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from tripwire.common.config import CostConfig
from tripwire.model.policy import Thresholds, fraud_cost


@dataclass(frozen=True)
class SearchResult:
    thresholds: Thresholds
    net_value_usd: float
    reviews_per_hour: float
    blocks_per_hour: float


def search(
    scores: np.ndarray,
    y: np.ndarray,
    amount: np.ndarray,
    w: np.ndarray,
    hours: float,
    capacity_per_hour: float,
    costs: CostConfig,
    grid: int = 400,
) -> SearchResult:
    """Exhaustive search over a score grid; review volume must fit analyst capacity.

    With prefix sums over txns sorted by score, any (review, block) pair is O(1):
    block the top k_b, review the next k_r - k_b.
    """
    order = np.argsort(-scores, kind="stable")
    s, yy, ww = scores[order], y[order], w[order]
    loss = fraud_cost(amount[order], costs)
    fraud_loss = np.concatenate([[0.0], np.cumsum(ww * loss * (yy == 1))])
    good = np.concatenate([[0.0], np.cumsum(ww * (yy == 0))])
    vol = np.concatenate([[0.0], np.cumsum(ww)])
    # candidate thresholds: dense in the top of the distribution, where decisions happen
    qs = np.unique(np.concatenate([np.linspace(0, 1, grid), 1 - np.geomspace(1e-6, 1, grid)]))
    cand = np.unique(np.concatenate([np.quantile(s, qs), [1.0 + 1e-9]]))
    asc = s[::-1]
    k = len(s) - np.searchsorted(asc, cand, side="left")  # rows with score >= t
    best = (-np.inf, cand[-1], cand[-1], 0.0, 0.0)
    for ib, kb in enumerate(k):
        kr = k[: ib + 1]  # review threshold <= block threshold  ->  kr >= kb
        reviews = (vol[kr] - vol[kb]) / hours
        ok = reviews <= capacity_per_hour
        if not ok.any():
            continue
        value = (
            fraud_loss[kb]
            - costs.false_block_usd * good[kb]
            + costs.review_catch_rate * (fraud_loss[kr] - fraud_loss[kb])
            - costs.review_usd * (vol[kr] - vol[kb])
        )
        value = np.where(ok, value, -np.inf)
        j = int(np.argmax(value))
        if value[j] > best[0]:
            best = (float(value[j]), cand[j], cand[ib], float(reviews[j]), vol[kb] / hours)
    v, tr, tb, rph, bph = best
    clip = lambda x: float(min(max(x, 0.0), 1.0))  # noqa: E731
    return SearchResult(Thresholds(clip(tr), clip(tb)), v, rph, float(bph))
