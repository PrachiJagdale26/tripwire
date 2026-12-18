"""Reason codes from SHAP values.

LightGBM computes exact TreeSHAP itself (`pred_contrib=True`): the same algorithm as
shap.TreeExplainer, without the extra dependency on the hot path. Contributions are in
log-odds and sum, with the bias column, to the raw score.
"""

from __future__ import annotations

from typing import Any

import lightgbm as lgb
import numpy as np
import pandas as pd


def shap_values(booster: lgb.Booster, x: pd.DataFrame, num_threads: int = 0) -> np.ndarray:
    """(n, n_features + 1): per-feature contributions plus the bias in the last column.

    The scorer passes num_threads=1: for a handful of rows, OpenMP's thread pool costs
    more than it saves and spin-waits burn CPU (measured in results/phase3.md)."""
    return np.asarray(booster.predict(x, pred_contrib=True, num_threads=num_threads))


def top_reasons(contrib: np.ndarray, x: pd.DataFrame, k: int = 3) -> list[list[dict[str, Any]]]:
    """The k features pushing each score up the most (positive contributions only).

    The 16 embedding columns mean nothing one by one, so they are reported as one
    reason, `card_sequence` (the sum of their contributions; SHAP values add up)."""
    names = list(x.columns)
    vals = x.to_numpy(dtype="float64")
    feat = contrib[:, :-1]
    emb = [j for j, n in enumerate(names) if n.startswith("emb_")]
    if emb:
        keep = [j for j in range(len(names)) if j not in set(emb)]
        feat = np.column_stack([feat[:, keep], feat[:, emb].sum(axis=1)])
        vals = np.column_stack([vals[:, keep], np.full(len(vals), np.nan)])
        names = [names[j] for j in keep] + ["card_sequence"]
    idx = np.argsort(-feat, axis=1)[:, :k]
    out = []
    for i, row in enumerate(idx):
        out.append(
            [
                {
                    "feature": names[j],
                    "value": None if np.isnan(vals[i, j]) else round(float(vals[i, j]), 4),
                    "shap": round(float(feat[i, j]), 4),
                }
                for j in row
                if feat[i, j] > 0
            ]
        )
    return out
