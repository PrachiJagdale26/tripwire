"""Batch feature job: 30-day spend profile per card, from the parquet offline store.

Run: python -m tripwire.stream.batch_profile   (make batch-profile)
Writes a snapshot to data/offline/card_profile/ and materialises it to Redis.
"""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

from tripwire.common.config import Config, get_config
from tripwire.common.feast_store import get_store
from tripwire.common.log import setup_logging

log = logging.getLogger("tripwire.batch_profile")
TWO_PI = 2 * np.pi


def compute_profile(txns: pd.DataFrame, as_of: pd.Timestamp) -> pd.DataFrame:
    """txns: card_id, amount, mcc, event_ts_ms. One row per card, stamped at as_of."""
    hour = (txns["event_ts_ms"].to_numpy() / 3_600_000) % 24
    df = pd.DataFrame(
        {
            "card_id": txns["card_id"].to_numpy(),
            "amount": txns["amount"].to_numpy(),
            "cos": np.cos(hour / 24 * TWO_PI),
            "sin": np.sin(hour / 24 * TWO_PI),
        }
    )
    g = df.groupby("card_id", sort=False)
    out = g["amount"].agg(amt_mean="mean", amt_std="std", txn_count_30d="size")
    out["amt_std"] = out["amt_std"].fillna(0.0)
    c, s = g["cos"].mean(), g["sin"].mean()
    out["active_hour_mean"] = (np.arctan2(s, c) / TWO_PI * 24) % 24
    r = np.sqrt(c**2 + s**2).clip(1e-6, 1)
    out["active_hour_std"] = np.minimum(np.sqrt(-2 * np.log(r)) / TWO_PI * 24, 12.0)
    counts = (
        txns.groupby(["card_id", "mcc"], sort=False)
        .size()
        .rename("n")
        .reset_index()
        .sort_values(["card_id", "n", "mcc"], ascending=[True, False, True])
    )
    counts["rank"] = counts.groupby("card_id").cumcount()
    top = counts[counts["rank"] < 3].pivot(index="card_id", columns="rank", values="mcc")
    for i in range(3):
        col = top[i] if i in top.columns else pd.Series(dtype=float)
        out[f"top_mcc_{i + 1}"] = col.reindex(out.index).fillna(-1).astype("int64")
    out["txn_count_30d"] = out["txn_count_30d"].astype("int64")
    # One timestamp resolution (ns) across every offline source: Feast joins them with
    # Dask, which fails on mixed ms/ns timestamp columns.
    out["event_timestamp"] = pd.Timestamp(as_of).as_unit("ns")
    return out.reset_index()


def run(cfg: Config, as_of: datetime | None = None) -> int:
    as_of = as_of or datetime.now(UTC)
    root = Path(cfg.feast.data_dir) / "offline"
    start = as_of - timedelta(days=30)
    dataset = ds.dataset(root / "transactions", format="parquet")
    ts = ds.field("event_timestamp")
    table = dataset.to_table(
        columns=["card_id", "amount", "mcc", "event_timestamp"],
        filter=(ts > pd.Timestamp(start)) & (ts <= pd.Timestamp(as_of)),
    )
    txns = table.to_pandas()
    txns["event_ts_ms"] = txns.pop("event_timestamp").astype("int64") // 1_000_000
    prof = compute_profile(txns, pd.Timestamp(as_of))
    out = root / "card_profile"
    out.mkdir(parents=True, exist_ok=True)
    prof.to_parquet(out / f"profile-{int(as_of.timestamp())}.parquet", index=False)
    t = time.perf_counter()
    get_store(cfg).write_to_online_store("card_profile_30d", prof)
    log.info(
        "profile for %d cards from %d txns; online write %.1fs",
        len(prof),
        len(txns),
        time.perf_counter() - t,
    )
    return len(prof)


def main() -> None:
    setup_logging()
    run(get_config())


if __name__ == "__main__":
    main()
