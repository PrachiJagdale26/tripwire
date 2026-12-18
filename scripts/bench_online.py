"""D4 benchmark: Feast online fetch of the scorer's full feature list, with and without
the python-mode on-demand view, at several batch sizes.

    docker compose exec scorer python scripts/bench_online.py   (inside the network)

Writes results/phase3-feast-bench.json.
"""

from __future__ import annotations

import json
import random
import statistics
import time
from pathlib import Path

import pandas as pd

from tripwire.common.config import get_config
from tripwire.common.feast_store import get_store
from tripwire.model.features import FEAST_FEATURES

STORED = [f for f in FEAST_FEATURES if not f.startswith("txn_derived:")]


def pct(xs: list[float], p: float) -> float:
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(p / 100 * len(xs)))] * 1000, 3)


def main() -> None:
    cfg = get_config()
    store = get_store(cfg)
    tx = pd.read_parquet(
        Path(cfg.feast.data_dir) / "offline" / "transactions" / "backfill.parquet",
        columns=["card_id", "device_id", "amount"],
    ).tail(200_000)
    rows = tx.to_dict("records")
    rng = random.Random(0)
    now = int(time.time() * 1000)
    out = {"measured_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "results": []}
    for batch in (1, 10, 50, 200):
        for name, feats in (("stored_only", STORED), ("with_odfv", FEAST_FEATURES)):
            n_iter = 400 if batch <= 10 else 100
            times = []
            for i in range(n_iter + 20):
                ents = (
                    [{**r, "txn_ts_ms": now} for r in rng.sample(rows, batch)]
                    if name == "with_odfv"
                    else [
                        {"card_id": r["card_id"], "device_id": r["device_id"]}
                        for r in rng.sample(rows, batch)
                    ]
                )
                s = time.perf_counter()
                store.get_online_features(features=feats, entity_rows=ents).to_dict()
                if i >= 20:  # warm-up excluded
                    times.append(time.perf_counter() - s)
            res = {
                "batch": batch,
                "features": name,
                "n": n_iter,
                "p50_ms": pct(times, 50),
                "p95_ms": pct(times, 95),
                "p99_ms": pct(times, 99),
                "per_row_p50_ms": round(statistics.median(times) * 1000 / batch, 3),
            }
            print(json.dumps(res))
            out["results"].append(res)
    Path("results/phase3-feast-bench.json").write_text(json.dumps(out, indent=2) + "\n")


if __name__ == "__main__":
    main()
