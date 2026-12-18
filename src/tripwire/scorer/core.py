"""Score a batch of transactions: Feast fetch -> vector -> predict -> SHAP -> policy.

SHAP reason codes are computed for REVIEW and BLOCK decisions; ALLOW rows carry [].

Shared by the Kafka loop and the HTTP API. Every stage is timed; the timings are
observed once per txn, so stage percentiles are per transaction, not per batch.
"""

from __future__ import annotations

import time
from typing import Any

import numpy as np
import pandas as pd
from feast import FeatureStore
from prometheus_client import Histogram

from tripwire.model.explain import shap_values, top_reasons
from tripwire.model.features import FEAST_FEATURES, build_vector, entity_rows
from tripwire.model.policy import decide
from tripwire.model.registry import LoadedModel

STAGES = ("fetch", "vector", "predict", "explain", "policy")
STAGE = Histogram(
    "tripwire_scorer_stage_seconds",
    "Per-txn time spent in each scoring stage",
    ["stage"],
    buckets=(0.0005, 0.001, 0.0025, 0.005, 0.0075, 0.01, 0.015, 0.025, 0.05, 0.1, 0.25, 1),
)


def score_batch(
    store: FeatureStore, model: LoadedModel, txns: list[dict[str, Any]]
) -> tuple[list[dict[str, Any]], dict[str, float]]:
    """Return one decision dict per txn, in order, plus stage timings in seconds."""
    t: dict[str, float] = {}
    df = pd.DataFrame(txns)
    s = time.perf_counter()
    feats = store.get_online_features(
        features=FEAST_FEATURES, entity_rows=entity_rows(df)
    ).to_dict()
    t["fetch"] = time.perf_counter() - s

    s = time.perf_counter()
    x = build_vector(feats, df)[model.features]
    t["vector"] = time.perf_counter() - s

    s = time.perf_counter()
    scores = np.asarray(model.booster.predict(x, num_threads=1))
    t["predict"] = time.perf_counter() - s

    # Reasons only where someone will read them: REVIEW (analyst) and BLOCK (customer,
    # support). TreeSHAP on every ALLOW was the slowest stage (results/phase3.md).
    s = time.perf_counter()
    flagged = np.flatnonzero(scores >= model.thresholds.review)
    reasons: list[list[dict[str, Any]]] = [[] for _ in txns]
    if len(flagged):
        xf = x.iloc[flagged]
        for i, r in zip(flagged, top_reasons(shap_values(model.booster, xf, 1), xf), strict=True):
            reasons[i] = r
    t["explain"] = time.perf_counter() - s

    s = time.perf_counter()
    decisions = decide(scores, model.thresholds)
    out = [
        {
            "txn_id": txn["txn_id"],
            "card_id": txn["card_id"],
            "device_id": txn["device_id"],
            "merchant_id": txn["merchant_id"],
            "amount": txn["amount"],
            "event_ts_ms": txn["event_ts_ms"],
            "score": round(float(sc), 6),
            "decision": str(d),
            "model_version": model.version,
            "thresholds": {"review": model.thresholds.review, "block": model.thresholds.block},
            "reasons": r,
            "degraded": False,
        }
        for txn, sc, d, r in zip(txns, scores, decisions, reasons, strict=True)
    ]
    t["policy"] = time.perf_counter() - s
    for stage in STAGES:
        h = STAGE.labels(stage)
        for _ in txns:
            h.observe(t[stage])
    return out, t
