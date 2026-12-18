"""Score a batch of transactions: Feast fetch -> vector -> predict -> SHAP -> policy.

SHAP reason codes are computed for REVIEW and BLOCK decisions; ALLOW rows carry [].

Shared by the Kafka loop and the HTTP API. Every stage is timed; the timings are
observed once per txn, so stage percentiles are per transaction, not per batch.

Degraded modes (decisions carry degraded=true and a degraded_reason):
* the feature fetch misses its budget or fails, or the breaker is open -> the batch is
  decided by the in-process rules (fallback.py); the model is not consulted;
* features are stale (the stream processor is behind) -> the model still scores, but
  the stricter of model and rules wins, because velocity features undercount.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeout
from typing import Any

import numpy as np
import pandas as pd
from feast import FeatureStore
from prometheus_client import Counter, Gauge, Histogram

from tripwire.model.explain import shap_values, top_reasons
from tripwire.model.features import FEAST_FEATURES, build_vector, entity_rows
from tripwire.model.policy import decide
from tripwire.model.registry import LoadedModel
from tripwire.scorer import fallback

STAGES = ("fetch", "vector", "predict", "explain", "policy")
STAGE = Histogram(
    "tripwire_scorer_stage_seconds",
    "Per-txn time spent in each scoring stage",
    ["stage"],
    buckets=(0.0005, 0.001, 0.0025, 0.005, 0.0075, 0.01, 0.015, 0.025, 0.05, 0.1, 0.25, 1),
)


BREAKER = Gauge("tripwire_scorer_breaker_open", "1 while the feature-store breaker is open")
FETCH_FAIL = Counter(
    "tripwire_scorer_fetch_failures_total", "Feature fetches that missed budget/failed", ["why"]
)


class Fetcher:
    """Feature fetch with a time budget and a circuit breaker.

    The fetch runs on one worker thread; the caller waits at most `budget_s`. A late
    fetch is abandoned (its result is discarded when it lands). After `trip_after`
    consecutive misses the breaker opens for `cooldown_s`: batches go straight to the
    rules without touching Redis. Then one batch is let through to probe (half-open).
    `budget_s=None` waits forever (the HTTP API, which has no SLA).
    """

    def __init__(
        self,
        store: FeatureStore,
        budget_s: float | None = None,
        trip_after: int = 3,
        cooldown_s: float = 5.0,
    ) -> None:
        self.store, self.budget_s = store, budget_s
        self.trip_after, self.cooldown_s = trip_after, cooldown_s
        self.pool = ThreadPoolExecutor(1, thread_name_prefix="feast-fetch")
        self.misses = 0
        self.open_until = 0.0

    def _get(self, rows: list[dict[str, Any]], features: list[str]) -> dict[str, list[Any]]:
        return self.store.get_online_features(features=features, entity_rows=rows).to_dict()

    def fetch_unbudgeted(
        self, rows: list[dict[str, Any]], features: list[str] = FEAST_FEATURES
    ) -> dict[str, list[Any]]:
        return self._get(rows, features)

    def fetch(
        self, rows: list[dict[str, Any]], features: list[str] = FEAST_FEATURES
    ) -> tuple[dict[str, list[Any]] | None, str]:
        if self.budget_s is None:
            return self._get(rows, features), ""
        now = time.monotonic()
        if now < self.open_until:
            return None, "breaker_open"
        fut = self.pool.submit(self._get, rows, features)
        try:
            feats = fut.result(timeout=self.budget_s)
        except FutureTimeout:
            return None, self._miss("feature_store_timeout")
        except Exception:  # noqa: BLE001 - any store failure falls back, never crashes
            return None, self._miss("feature_store_error")
        self.misses = 0
        BREAKER.set(0)
        return feats, ""

    def _miss(self, why: str) -> str:
        FETCH_FAIL.labels(why).inc()
        self.misses += 1
        if self.misses >= self.trip_after:
            self.open_until = time.monotonic() + self.cooldown_s
            self.misses = self.trip_after - 1  # half-open: one more miss re-opens it
            BREAKER.set(1)
        return why


def rules_batch(
    rules: fallback.RuleState, txns: list[dict[str, Any]], reason: str
) -> list[dict[str, Any]]:
    out = []
    for txn in txns:
        verdict, hit = rules.decide(txn)
        out.append(
            {
                **_ids(txn),
                "score": -1.0,  # no model score: rules only
                "decision": verdict,
                "model_version": fallback.VERSION,
                "thresholds": {"review": -1.0, "block": -1.0},
                "reasons": hit,
                "degraded": True,
                "degraded_reason": reason,
            }
        )
    return out


def _ids(txn: dict[str, Any]) -> dict[str, Any]:
    keys = ("txn_id", "card_id", "device_id", "merchant_id", "amount", "event_ts_ms")
    return {k: txn[k] for k in keys}


def score_batch(
    fetcher: Fetcher,
    model: LoadedModel,
    txns: list[dict[str, Any]],
    rules: fallback.RuleState | None = None,
    stale: bool = False,
    monitor: Callable[[pd.DataFrame, np.ndarray], None] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, float]]:
    """Return one decision dict per txn, in order, plus stage timings in seconds."""
    t: dict[str, float] = {}
    df = pd.DataFrame(txns)
    s = time.perf_counter()
    feats, why = fetcher.fetch(
        entity_rows(df), model.feast_features if model is not None else FEAST_FEATURES
    )
    t["fetch"] = time.perf_counter() - s
    if feats is None:
        if rules is None:
            raise RuntimeError(f"feature fetch failed ({why}) and no fallback configured")
        STAGE.labels("fetch").observe(t["fetch"])
        return rules_batch(rules, txns, why), t

    s = time.perf_counter()
    x = build_vector(feats, df, model.gru)[model.features]
    t["vector"] = time.perf_counter() - s

    s = time.perf_counter()
    scores = np.asarray(model.booster.predict(x, num_threads=1))
    t["predict"] = time.perf_counter() - s
    if monitor is not None:
        monitor(x, scores)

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
    decisions = [str(d) for d in decide(scores, model.thresholds)]
    if stale and rules is not None:
        # Velocity features undercount while the stream processor is behind: take the
        # stricter of model and rules, and say so on the decision.
        for i, txn in enumerate(txns):
            verdict, hit = rules.decide(txn)
            if fallback.RANK[verdict] > fallback.RANK[decisions[i]]:
                decisions[i], reasons[i] = verdict, hit
    out = [
        {
            **_ids(txn),
            "score": round(float(sc), 6),
            "decision": d,
            "model_version": model.version,
            "thresholds": {"review": model.thresholds.review, "block": model.thresholds.block},
            "reasons": r,
            "degraded": stale,
            "degraded_reason": "stale_features" if stale else None,
        }
        for txn, sc, d, r in zip(txns, scores, decisions, reasons, strict=True)
    ]
    t["policy"] = time.perf_counter() - s
    for stage in STAGES:
        h = STAGE.labels(stage)
        for _ in txns:
            h.observe(t[stage])
    return out, t
