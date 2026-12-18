"""Check `point_in_time_join` against Feast's get_historical_features on real txns.

    uv run python scripts/compare_offline_join.py 2026-12-18T02:00:00 2026-12-18T11:00:00

Samples 4,000 txns from each given hour of the offline store, joins them both ways
(at txn - 1 ms, as training does) and prints, per feature, how many rows differ.
"""

import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

from tripwire.common.config import get_config
from tripwire.common.feast_store import get_store
from tripwire.features.offline_join import point_in_time_join
from tripwire.model.features import FEAST_FEATURES
from tripwire.stream.sinks import reading_offline_store


def entity_rows(root: Path, hours: list[str]) -> pd.DataFrame:
    t = ds.dataset(str(root / "transactions"), format="parquet").to_table(
        columns=["card_id", "device_id", "amount", "event_timestamp"]
    )
    t = t.to_pandas()
    t["event_timestamp"] = pd.to_datetime(t["event_timestamp"], utc=True)
    parts = []
    for h in hours:
        s = pd.Timestamp(h, tz="UTC")
        w = t[(t.event_timestamp >= s) & (t.event_timestamp < s + pd.Timedelta(hours=1))]
        parts.append(w.sample(min(4000, len(w)), random_state=1))
    tx = pd.concat(parts, ignore_index=True)
    return pd.DataFrame(
        {
            "row": np.arange(len(tx)),
            "card_id": tx.card_id,
            "device_id": tx.device_id,
            "event_timestamp": tx.event_timestamp - pd.Timedelta(milliseconds=1),
            "amount": tx.amount,
            "txn_ts_ms": tx.event_timestamp.astype("int64") // 1_000_000,
        }
    )


def main() -> None:
    hours = sys.argv[1:]
    cfg = get_config()
    store = get_store(cfg)
    root = Path(cfg.feast.data_dir) / "offline"
    with reading_offline_store(root):
        ent = entity_rows(root, hours)
        s = time.perf_counter()
        mine = point_in_time_join(store, ent, FEAST_FEATURES)
        mine_s = time.perf_counter() - s
        s = time.perf_counter()
        parts = []
        for h in hours:  # Feast needs hourly calls to stay in memory
            lo = pd.Timestamp(h, tz="UTC") - pd.Timedelta(milliseconds=1)
            p = ent[
                (ent.event_timestamp >= lo) & (ent.event_timestamp < lo + pd.Timedelta(hours=1))
            ]
            parts.append(store.get_historical_features(p, features=FEAST_FEATURES).to_df())
        feast = pd.concat(parts).sort_values("row").reset_index(drop=True)
        feast_s = time.perf_counter() - s
    print(f"entity rows {len(ent)}, Feast rows {len(feast)}, ours {len(mine)}")
    print(f"seconds: Feast {feast_s:.1f}, ours {mine_s:.1f}")
    mine = mine.set_index("row").loc[feast["row"]].reset_index()
    for ref in FEAST_FEATURES:
        c = ref.split(":")[1]
        x = pd.to_numeric(feast[c], errors="coerce").to_numpy(float)
        y = pd.to_numeric(mine[c], errors="coerce").to_numpy(float)
        same = (np.isnan(x) & np.isnan(y)) | np.isclose(x, y, rtol=1e-9, atol=1e-9)
        nulls = f"nulls Feast {np.isnan(x).sum():5d} ours {np.isnan(y).sum():5d}"
        print(f"{c:24s} differ {(~same).sum():6d}   {nulls}")


if __name__ == "__main__":
    main()
