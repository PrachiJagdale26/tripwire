"""The model's feature vector, built the same way for training and for serving.

Both paths fetch the same Feast features (training: point-in-time join at txn - 1 ms;
serving: get_online_features), then call `build_vector` on the result. That single
function is where train/serve skew would otherwise creep in:

* Velocity age adjustment. A pushed velocity row is the card's state as of its last txn
  (`velocity_as_of_ms`). If that is older than a window, the window is empty by now, so
  it is zeroed. A missing row (TTL expired, or a card never seen) means zero activity.
* Request features (mcc, channel) come from the txn itself, not from Feast.
* Sequence features (Phase 6, only for models trained with an embedding model): the
  card's GRU state before this txn (`card_embedding`, pushed by the embedding pusher)
  and `seq_surprise`, how unlikely this txn's category and amount are under that state.
  A state already at or past the txn's time (the pusher got ahead of the scorer) is
  treated as missing: training never sees one, since it joins at txn - 1 ms.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np
import pandas as pd

from tripwire.embeddings.model import HIDDEN, NumpyGRU, amount_bucket, mcc_index
from tripwire.stream.windows import HOUR, MIN, TEN_MIN

FEAST_FEATURES = [
    "card_velocity:txn_count_1m",
    "card_velocity:txn_count_10m",
    "card_velocity:txn_count_1h",
    "card_velocity:txn_sum_1m",
    "card_velocity:txn_sum_10m",
    "card_velocity:txn_sum_1h",
    "card_velocity:distinct_merchants_1h",
    "card_velocity:velocity_as_of_ms",
    "device_graph:cards_per_device_24h",
    "card_profile_30d:amt_mean",
    "card_profile_30d:amt_std",
    "card_profile_30d:top_mcc_1",
    "card_profile_30d:top_mcc_2",
    "card_profile_30d:top_mcc_3",
    "card_profile_30d:txn_count_30d",
    "txn_derived:amount_ratio",
    "txn_derived:amount_zscore",
    "txn_derived:hour_deviation",
    "txn_derived:is_new_device",
]

WINDOWS = {"1m": MIN, "10m": TEN_MIN, "1h": HOUR}
VELOCITY = [f"txn_{kind}_{w}" for w in WINDOWS for kind in ("count", "sum")]

# Model inputs, in order. Monotone +1: more activity can only raise the score.
MODEL_FEATURES = [
    "amount",
    "mcc",
    "is_online",
    "mcc_in_top3",
    *VELOCITY,
    "distinct_merchants_1h",
    "cards_per_device_24h",
    "is_new_device",
    "amount_ratio",
    "amount_zscore",
    "hour_deviation",
    "amt_mean",
    "amt_std",
    "txn_count_30d",
]
MONOTONE_UP = {*VELOCITY, "distinct_merchants_1h", "cards_per_device_24h", "is_new_device"}
CATEGORICAL = ["mcc"]

EMB = [f"emb_{i}" for i in range(HIDDEN)]
SEQ_FEATURES = [*EMB, "seq_surprise"]
EMBEDDING_FEAST = [f"card_embedding:{c}" for c in (*EMB, "embedding_as_of_ms")]


def feast_features(gru: NumpyGRU | None = None) -> list[str]:
    return FEAST_FEATURES + (EMBEDDING_FEAST if gru is not None else [])


def model_features(gru: NumpyGRU | None = None) -> list[str]:
    return MODEL_FEATURES + (SEQ_FEATURES if gru is not None else [])


def monotone_constraints(features: list[str] | None = None) -> list[int]:
    return [1 if f in MONOTONE_UP else 0 for f in (features or MODEL_FEATURES)]


def _num(values: Any) -> np.ndarray:
    return pd.to_numeric(pd.Series(values), errors="coerce").to_numpy(dtype="float64")


def build_vector(
    feats: Mapping[str, Sequence[Any]], txns: pd.DataFrame, gru: NumpyGRU | None = None
) -> pd.DataFrame:
    """feats: Feast output columns (short names), row-aligned with txns.

    txns needs amount, mcc, channel, event_ts_ms. Returns model_features(gru) columns.
    """
    n = len(txns)
    ts = txns["event_ts_ms"].to_numpy(dtype="float64")
    as_of = _num(feats["velocity_as_of_ms"])
    age = ts - as_of  # NaN when no velocity row
    out: dict[str, np.ndarray] = {
        "amount": txns["amount"].to_numpy(dtype="float64"),
        "mcc": txns["mcc"].to_numpy(dtype="int64"),
        "is_online": (txns["channel"].to_numpy() == "online").astype("int64"),
    }
    tops = np.column_stack([_num(feats[f"top_mcc_{i}"]) for i in (1, 2, 3)])
    out["mcc_in_top3"] = (tops == out["mcc"][:, None]).any(axis=1).astype("int64")
    for w, span in WINDOWS.items():
        alive = age <= span  # False for NaN too
        for kind in ("count", "sum"):
            col = f"txn_{kind}_{w}"
            out[col] = np.where(alive, np.nan_to_num(_num(feats[col])), 0.0)
    out["distinct_merchants_1h"] = np.where(
        age <= HOUR, np.nan_to_num(_num(feats["distinct_merchants_1h"])), 0.0
    )
    out["cards_per_device_24h"] = np.nan_to_num(_num(feats["cards_per_device_24h"]))
    for col in (
        "is_new_device",
        "amount_ratio",
        "amount_zscore",
        "hour_deviation",
        "amt_mean",
        "amt_std",
        "txn_count_30d",
    ):
        out[col] = _num(feats[col])  # NaN stays NaN: LightGBM learns a missing branch
    if gru is not None:
        out.update(sequence_features(feats, txns, gru))
    df = pd.DataFrame(out, index=range(n))
    return df[model_features(gru)]


def sequence_features(
    feats: Mapping[str, Sequence[Any]], txns: pd.DataFrame, gru: NumpyGRU
) -> dict[str, np.ndarray]:
    ts = txns["event_ts_ms"].to_numpy(dtype="float64")
    h = np.column_stack([_num(feats[c]) for c in EMB])
    ok = ~np.isnan(h).any(axis=1) & (_num(feats["embedding_as_of_ms"]) < ts)
    h[~ok] = np.nan
    surprise = np.full(len(ts), np.nan)
    if ok.any():
        mcc = mcc_index(txns["mcc"].to_numpy()[ok])
        amt = amount_bucket(txns["amount"].to_numpy()[ok])
        surprise[ok] = gru.surprise(h[ok].astype("float32"), mcc, amt)
    return {**{c: h[:, i] for i, c in enumerate(EMB)}, "seq_surprise": surprise}


def entity_rows(txns: pd.DataFrame) -> list[dict[str, Any]]:
    """Online request rows: entity keys plus the ODFV request fields."""
    return [
        {"card_id": c, "device_id": d, "amount": float(a), "txn_ts_ms": int(t)}
        for c, d, a, t in txns[["card_id", "device_id", "amount", "event_ts_ms"]].itertuples(
            index=False, name=None
        )
    ]
