"""Point-in-time training set: txns + labels + Feast historical features.

Labels are chargebacks (attack and dispute) that had *arrived* by the label cutoff:
what a real team would have. Ground truth (data/ground_truth) never enters a training
row; evaluate.py uses it only to report per-attack recall.

Every txn is joined at event_ts - 1 ms, i.e. on the state *before* it, which is what the
scorer sees online (the stream processor has not processed the txn yet when it is scored).
"""

from __future__ import annotations

import glob
import json
import logging
import time
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from feast import FeatureStore

from tripwire.common.config import Config
from tripwire.common.feast_store import get_store
from tripwire.model.features import FEAST_FEATURES, build_vector

log = logging.getLogger(__name__)
TXN_COLS = ["txn_id", "card_id", "device_id", "merchant_id", "mcc", "amount", "channel"]


@dataclass
class Dataset:
    x: pd.DataFrame  # MODEL_FEATURES
    meta: pd.DataFrame  # txn_id, event_ts_ms, amount, label, sample_weight, label_ts_ms
    window: tuple[int, int]
    label_cutoff_ms: int
    stats: dict[str, float]


def window_bounds(cfg: Config) -> tuple[int, int]:
    info = json.loads((Path(cfg.feast.data_dir) / "backfill.json").read_text())
    return int(info["window_start_ms"]), int(info["window_end_ms"])


def load_txns(data: Path, start_ms: int, end_ms: int) -> pa.Table:
    """Window rows only, as Arrow (compact strings): the full file is ~13M rows."""
    lo = pd.Timestamp(start_ms, unit="ms", tz="UTC")
    hi = pd.Timestamp(end_ms, unit="ms", tz="UTC")
    parts = []
    for f in sorted(glob.glob(str(data / "offline" / "transactions" / "*.parquet"))):
        t = pq.read_table(
            f,
            columns=[*TXN_COLS, "event_timestamp"],
            filters=[("event_timestamp", ">=", lo), ("event_timestamp", "<", hi)],
        )
        if t.num_rows:
            parts.append(t.cast(parts[0].schema) if parts else t)
    return pa.concat_tables(parts)


def _arrivals(df: pd.DataFrame) -> pd.DataFrame:
    """txn_id + arrival time. The backfill file calls it event_ts_ms; the stream
    processor's live chargeback files call it chargeback_ts_ms."""
    ts = "chargeback_ts_ms" if "chargeback_ts_ms" in df else "event_ts_ms"
    return df[["txn_id", ts]].rename(columns={ts: "label_ts_ms"}).astype({"label_ts_ms": "int64"})


def load_labels(data: Path, cutoff_ms: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(arrived by the cutoff, still pending). Pending ones exist only in the simulator's
    future-dated label files; they are counted for reporting, never used as labels."""
    files = glob.glob(str(data / "labels" / "*.parquet")) + glob.glob(
        str(data / "offline" / "chargebacks" / "*.parquet")
    )
    lb = pd.concat([_arrivals(pd.read_parquet(f)) for f in files], ignore_index=True)
    lb = lb.sort_values("label_ts_ms").drop_duplicates("txn_id")
    return lb[lb["label_ts_ms"] <= cutoff_ms], lb[lb["label_ts_ms"] > cutoff_ms]


def historical_features(cfg: Config, ent: pd.DataFrame) -> pd.DataFrame:
    """Feast point-in-time join, one call per `join_chunk_hours` of entity time.

    The file (Dask) offline store merges every entity row with all of that key's feature
    rows before filtering. Feast trims source rows to [chunk start - TTL, chunk end],
    so time chunks keep each merge small: one 6-hour call needs >13 GB, hourly ~2 GB.
    """
    store = get_store(cfg)
    step = pd.Timedelta(hours=cfg.training.join_chunk_hours)
    lo, hi = ent["event_timestamp"].min(), ent["event_timestamp"].max()
    out = []
    t = lo
    while t <= hi:
        part = ent[(ent["event_timestamp"] >= t) & (ent["event_timestamp"] < t + step)]
        if len(part):
            out.append(_join(store, part))
        t += step
    return pd.concat(out, ignore_index=True).sort_values("row").reset_index(drop=True)


def _join(store: FeatureStore, part: pd.DataFrame, depth: int = 0) -> pd.DataFrame:
    """One Feast call. Dask can fail to compute partition divisions when a partition's
    joined timestamps are all null (rows past a view's TTL); halve and retry."""
    s = time.perf_counter()
    try:
        df = store.get_historical_features(part, features=FEAST_FEATURES).to_df()
    except NotImplementedError:
        if depth >= 3 or len(part) < 2:
            raise
        log.warning("Feast/Dask join failed on %d rows; retrying in halves", len(part))
        mid = len(part) // 2
        part = part.sort_values("event_timestamp")
        return pd.concat(
            [_join(store, part.iloc[:mid], depth + 1), _join(store, part.iloc[mid:], depth + 1)]
        )
    log.info("joined %d rows in %.1fs", len(part), time.perf_counter() - s)
    return df


def load_analyst_labels(cfg: Config, cutoff_ms: int) -> pd.DataFrame:
    """Analyst verdicts that had arrived by the cutoff (Postgres `labels`, source=analyst)."""
    import psycopg

    with psycopg.connect(cfg.postgres.dsn()) as conn:
        rows = conn.execute(
            "SELECT txn_id, (extract(epoch FROM label_ts) * 1000)::bigint, is_fraud"
            " FROM labels WHERE source = 'analyst' AND label_ts <= to_timestamp(%s / 1000.0)",
            (cutoff_ms,),
        ).fetchall()
    return pd.DataFrame(rows, columns=["txn_id", "label_ts_ms", "is_fraud"])


def build(
    cfg: Config,
    start_ms: int,
    end_ms: int,
    label_cutoff_ms: int,
    seed: int = 0,
    analyst: pd.DataFrame | None = None,
    mature_before_ms: int | None = None,
) -> Dataset:
    """Point-in-time training rows for txns in [start_ms, end_ms).

    Labels: chargebacks arrived by `label_cutoff_ms`, plus analyst verdicts if given
    (analyst fraud = positive). With `mature_before_ms` (live windows, whose chargeback
    window is still open), an unlabelled txn is only a negative if it happened before
    that time or an analyst cleared it; younger unlabelled txns are left out, not guessed.
    """
    data = Path(cfg.feast.data_dir)
    t0 = time.perf_counter()
    table = load_txns(data, start_ms, end_ms)
    labels, pending = load_labels(data, label_cutoff_ms)
    cleared = pa.array([], type=pa.string())
    if analyst is not None and len(analyst):
        fraud = analyst[analyst["is_fraud"]][["txn_id", "label_ts_ms"]]
        labels = pd.concat([labels, fraud]).sort_values("label_ts_ms").drop_duplicates("txn_id")
        cleared = pa.array(analyst.loc[~analyst["is_fraud"], "txn_id"], type=pa.string())
    ids = table.column("txn_id")
    # Typed explicitly: an empty pandas column becomes a `null` Arrow array, which is_in rejects.
    pos_ids = pa.array(labels["txn_id"], type=pa.string())
    is_pos = pc.is_in(ids, value_set=pos_ids).to_numpy(zero_copy_only=False)
    is_pending = pc.is_in(ids, value_set=pa.array(pending["txn_id"], type=pa.string()))
    pending_in_window = int(pc.sum(is_pending).as_py() or 0)

    # Keep every positive and a seeded fraction of negatives; weights undo the sampling.
    # Sampling happens on the Arrow table, before anything becomes Python objects.
    rate = cfg.training.negative_sample_rate
    rng = np.random.default_rng(seed)
    neg_ok = np.ones(table.num_rows, dtype=bool)
    if mature_before_ms is not None:
        col = table.column("event_timestamp")
        ms = pc.cast(col, pa.timestamp("ms", tz=col.type.tz), safe=False)
        ts_ms = pc.cast(ms, pa.int64()).to_numpy(zero_copy_only=False)
        neg_ok = (ts_ms < mature_before_ms) | pc.is_in(ids, value_set=cleared).to_numpy(
            zero_copy_only=False
        )
    immature = int((~is_pos & ~neg_ok).sum())
    keep = is_pos | (neg_ok & (rng.random(table.num_rows) < rate))
    n_all, pos_all = table.num_rows, int(is_pos.sum())
    tx = table.filter(pa.array(keep)).to_pandas()
    del table
    tx = tx.drop_duplicates("txn_id")
    tx["event_ts_ms"] = tx["event_timestamp"].astype("int64") // 1_000_000
    tx = tx.sort_values("event_ts_ms", kind="stable", ignore_index=True)
    tx = tx.merge(labels, on="txn_id", how="left")
    tx["label"] = tx["label_ts_ms"].notna().astype("int64")
    tx["sample_weight"] = np.where(tx["label"] == 1, 1.0, 1.0 / rate)

    ent = pd.DataFrame(
        {
            "row": np.arange(len(tx)),
            "card_id": tx["card_id"],
            "device_id": tx["device_id"],
            "event_timestamp": tx["event_timestamp"] - pd.Timedelta(milliseconds=1),
            "amount": tx["amount"],
            "txn_ts_ms": tx["event_ts_ms"],
        }
    )
    t1 = time.perf_counter()
    feats = historical_features(cfg, ent)
    join_s = time.perf_counter() - t1
    # Feast dedupes entity rows on (keys, timestamp): two txns on one card+device in the
    # same millisecond collapse to one. Drop those few rows rather than guess.
    dropped = len(tx) - len(feats)
    if dropped < 0 or dropped > max(10, 1e-4 * len(tx)) or feats["row"].duplicated().any():
        raise RuntimeError(f"Feast returned {len(feats)} rows for {len(tx)} entity rows")
    tx = tx.iloc[feats["row"].to_numpy()].reset_index(drop=True)
    x = build_vector({c: feats[c] for c in feats.columns}, tx)
    meta = tx[["txn_id", "card_id", "event_ts_ms", "amount", "label", "sample_weight"]].copy()
    meta["label_ts_ms"] = tx["label_ts_ms"]
    stats = {
        "txns_in_window": n_all,
        "positives_in_window": pos_all,
        "labels_pending_at_cutoff": pending_in_window,
        "unlabelled_too_young_dropped": immature,
        "rows": len(tx),
        "rows_dropped_same_ms_collision": dropped,
        "positives": int(tx["label"].sum()),
        "negative_sample_rate": rate,
        "feast_join_s": round(join_s, 1),
        "build_s": round(time.perf_counter() - t0, 1),
    }
    log.info("dataset: %s", stats)
    return Dataset(x, meta, (start_ms, end_ms), label_cutoff_ms, stats)
