"""Offline evaluation. Ground truth is read here, and only here, for reporting."""

from __future__ import annotations

import glob
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from tripwire.common.config import CostConfig
from tripwire.model.policy import ALLOW, BLOCK, REVIEW, net_value


def average_precision(y: np.ndarray, s: np.ndarray, w: np.ndarray) -> float:
    """Weighted area under the precision-recall curve (step-wise, like sklearn)."""
    order = np.argsort(-s, kind="stable")
    y, w = y[order], w[order]
    tp = np.cumsum(w * y)
    fp = np.cumsum(w * (1 - y))
    total = tp[-1]
    if total == 0:
        return float("nan")
    precision = tp / np.maximum(tp + fp, 1e-12)
    recall = tp / total
    return float(np.sum(np.diff(np.concatenate([[0.0], recall])) * precision))


def ground_truth(data: Path) -> pd.DataFrame:
    files = glob.glob(str(data / "ground_truth" / "*.parquet"))
    gt = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    return gt[["txn_id", "attack_type"]].drop_duplicates("txn_id")


def report(
    meta: pd.DataFrame,
    scores: np.ndarray,
    decisions: np.ndarray,
    hours: float,
    costs: CostConfig,
    truth: pd.DataFrame,
) -> dict[str, Any]:
    m = meta.assign(score=scores, decision=decisions).merge(truth, on="txn_id", how="left")
    y, w = m["label"].to_numpy(), m["sample_weight"].to_numpy()
    is_attack = m["attack_type"].notna().to_numpy().astype("int64")
    amt = m["amount"].to_numpy()
    d = m["decision"].to_numpy()
    out: dict[str, Any] = {
        "rows": len(m),
        "hours": hours,
        "ap_vs_chargebacks": round(average_precision(y, scores, w), 4),
        "ap_vs_ground_truth": round(average_precision(is_attack, scores, w), 4),
        "net_value_usd_per_hour": round(net_value(d, y, amt, w, costs) / hours, 2),
        "reviews_per_hour": round(float(w[d == REVIEW].sum()) / hours, 1),
        "blocks_per_hour": round(float(w[d == BLOCK].sum()) / hours, 1),
    }
    normal = is_attack == 0
    wn = w[normal]
    out["normal_blocked_rate"] = round(float(wn[d[normal] == BLOCK].sum() / wn.sum()), 6)
    out["normal_reviewed_rate"] = round(float(wn[d[normal] == REVIEW].sum() / wn.sum()), 6)
    per: dict[str, Any] = {}
    for kind, g in m[m["attack_type"].notna()].groupby("attack_type"):
        gw = g["sample_weight"].to_numpy()
        gd = g["decision"].to_numpy()
        per[str(kind)] = {
            "txns": round(float(gw.sum())),
            "blocked": round(float(gw[gd == BLOCK].sum() / gw.sum()), 4),
            "blocked_or_reviewed": round(float(gw[gd != ALLOW].sum() / gw.sum()), 4),
            "labelled_by_chargeback": round(float((g["label"] * gw).sum() / gw.sum()), 4),
        }
    out["per_attack"] = per
    return out
