"""Three-band decision policy and the cost model behind its thresholds."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from tripwire.common.config import CostConfig

ALLOW, REVIEW, BLOCK = "ALLOW", "REVIEW", "BLOCK"


@dataclass(frozen=True)
class Thresholds:
    review: float
    block: float

    def __post_init__(self) -> None:
        if not 0 <= self.review <= self.block <= 1:
            raise ValueError(f"need 0 <= review <= block <= 1, got {self}")


def decide(scores: np.ndarray, t: Thresholds) -> np.ndarray:
    return np.where(scores >= t.block, BLOCK, np.where(scores >= t.review, REVIEW, ALLOW))


def fraud_cost(amount: np.ndarray, costs: CostConfig) -> np.ndarray:
    """Loss if a fraud txn is allowed: its amount, with a floor (test cards get resold)."""
    return np.maximum(amount, costs.fraud_floor_usd)


def net_value(
    decisions: np.ndarray, y: np.ndarray, amount: np.ndarray, w: np.ndarray, costs: CostConfig
) -> float:
    """Dollars saved versus allowing everything (w: sample weights for sampled sets)."""
    loss = fraud_cost(amount, costs)
    fraud, good = y == 1, y == 0
    block, review = decisions == BLOCK, decisions == REVIEW
    v = (
        np.sum(w[block & fraud] * loss[block & fraud])
        - np.sum(w[block & good]) * costs.false_block_usd
        + np.sum(w[review & fraud] * loss[review & fraud]) * costs.review_catch_rate
        - np.sum(w[review]) * costs.review_usd
    )
    return float(v)
