"""Train, pick thresholds, evaluate, register.

    python -m tripwire.training.train [--promote] [--start-ms ..] [--end-ms ..]   (make train)

Time splits only, oldest first: train | val (early stopping + threshold search) | test.
Sample weights = sampling correction x class weight x cost weight:
* class weight balances total positive and negative weight (no resampling, no SMOTE);
* cost weight scales each fraud by its loss (amount, floored: see config costs).
"""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
import time
from pathlib import Path
from typing import Any

import lightgbm as lgb
import numpy as np
import pandas as pd

from tripwire.common.config import Config, get_config
from tripwire.common.log import setup_logging
from tripwire.model import registry
from tripwire.model.explain import shap_values
from tripwire.model.features import (
    CATEGORICAL,
    FEAST_FEATURES,
    MODEL_FEATURES,
    monotone_constraints,
)
from tripwire.model.policy import decide, fraud_cost
from tripwire.model.thresholds import search
from tripwire.stream.sinks import TRAINING_LOCK
from tripwire.stream.windows import HOUR
from tripwire.training import evaluate
from tripwire.training.dataset import Dataset, build, window_bounds

log = logging.getLogger("tripwire.train")


def split(ds: Dataset, cfg: Config) -> dict[str, np.ndarray]:
    _, end = ds.window
    test_from = end - int(cfg.training.test_hours * HOUR)
    val_from = test_from - int(cfg.training.val_hours * HOUR)
    ts = ds.meta["event_ts_ms"].to_numpy()
    return {
        "train": ts < val_from,
        "val": (ts >= val_from) & (ts < test_from),
        "test": ts >= test_from,
    }


def training_weights(meta: pd.DataFrame, cfg: Config) -> np.ndarray:
    y = meta["label"].to_numpy()
    w = meta["sample_weight"].to_numpy().copy()
    cost = fraud_cost(meta["amount"].to_numpy(), cfg.costs)
    pos = y == 1
    w[pos] *= cost[pos] / cost[pos].mean()  # within-class: expensive frauds count more
    w[pos] *= w[~pos].sum() / w[pos].sum()  # between classes: balanced total weight
    return w


def fit(
    x: pd.DataFrame,
    y: np.ndarray,
    w: np.ndarray,
    xv: pd.DataFrame,
    yv: np.ndarray,
    wv: np.ndarray,
    params: dict[str, Any],
) -> lgb.Booster:
    p = dict(params)
    rounds = int(p.pop("num_boost_round", 400))
    stop = int(p.pop("early_stopping_rounds", 40))
    p.update(
        objective="binary",
        metric="average_precision",
        monotone_constraints=monotone_constraints(),
        monotone_constraints_method="advanced",
        verbose=-1,
        seed=7,
        deterministic=True,
        num_threads=4,
    )
    dtrain = lgb.Dataset(x, y, weight=w, categorical_feature=CATEGORICAL, free_raw_data=False)
    dval = lgb.Dataset(xv, yv, weight=wv, reference=dtrain, categorical_feature=CATEGORICAL)
    return lgb.train(
        p, dtrain, rounds, valid_sets=[dval], callbacks=[lgb.early_stopping(stop, verbose=False)]
    )


def git_commit() -> str:
    try:
        return subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, check=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def run(cfg: Config, start_ms: int | None, end_ms: int | None, promote: bool) -> dict[str, Any]:
    t0 = time.perf_counter()
    wstart, wend = window_bounds(cfg)
    start, end = start_ms or wstart, end_ms or wend
    cutoff = int(time.time() * 1000)
    ds = build(cfg, start, end, cutoff)
    masks = split(ds, cfg)
    y = ds.meta["label"].to_numpy()
    tw = training_weights(ds.meta, cfg)
    sw = ds.meta["sample_weight"].to_numpy()
    tr, va, te = masks["train"], masks["val"], masks["test"]
    t1 = time.perf_counter()
    booster = fit(ds.x[tr], y[tr], tw[tr], ds.x[va], y[va], tw[va], cfg.training.params)
    train_s = time.perf_counter() - t1

    scores = booster.predict(ds.x)
    found = search(
        scores[va],
        y[va],
        ds.meta["amount"].to_numpy()[va],
        sw[va],
        cfg.training.val_hours,
        cfg.analysts.capacity_per_hour,
        cfg.costs,
    )
    truth = evaluate.ground_truth(Path(cfg.feast.data_dir))
    metrics = {
        name: evaluate.report(
            ds.meta[m].reset_index(drop=True),
            scores[m],
            decide(scores[m], found.thresholds),
            hours,
            cfg.costs,
            truth,
        )
        for name, m, hours in (
            ("val", va, cfg.training.val_hours),
            ("test", te, cfg.training.test_hours),
        )
    }
    contrib = shap_values(booster, ds.x[te])
    importance = {
        "gain": dict(
            zip(MODEL_FEATURES, booster.feature_importance("gain").round(1).tolist(), strict=True)
        ),
        "mean_abs_shap_test": dict(
            zip(MODEL_FEATURES, np.abs(contrib[:, :-1]).mean(axis=0).round(4).tolist(), strict=True)
        ),
    }
    version = registry.new_version()
    manifest = {
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "git_commit": git_commit(),
        "algorithm": "lightgbm",
        "lightgbm_version": lgb.__version__,
        "features": MODEL_FEATURES,
        "feast_features": FEAST_FEATURES,
        "categorical": CATEGORICAL,
        "monotone_constraints": dict(zip(MODEL_FEATURES, monotone_constraints(), strict=True)),
        "params": cfg.training.params,
        "best_iteration": booster.best_iteration,
        "data": {
            "window_start_ms": start,
            "window_end_ms": end,
            "label_cutoff_ms": cutoff,
            "label_source": "chargebacks arrived by label_cutoff (attack + dispute)",
            "point_in_time": "features joined at event_ts - 1 ms",
            "splits_ms": {
                k: [int(ds.meta["event_ts_ms"][m].min()), int(ds.meta["event_ts_ms"][m].max())]
                for k, m in masks.items()
            },
            "split_rows": {k: int(m.sum()) for k, m in masks.items()},
            "split_positives": {k: int(y[m].sum()) for k, m in masks.items()},
            **ds.stats,
        },
        "weights": {
            "costs": cfg.costs.model_dump(),
            "scheme": "sampling correction x balanced class weight x fraud cost (amount, floored)",
        },
        "thresholds": {
            "review": found.thresholds.review,
            "block": found.thresholds.block,
            "chosen_on": "val",
            "review_capacity_per_hour": cfg.analysts.capacity_per_hour,
            "val_net_value_usd": round(found.net_value_usd, 2),
            "val_reviews_per_hour": round(found.reviews_per_hour, 1),
        },
        "metrics": metrics,
        "timings_s": {
            "dataset": ds.stats["build_s"],
            "train": round(train_s, 1),
            "total": round(time.perf_counter() - t0, 1),
        },
    }
    root = Path(cfg.training.models_dir)
    registry.save(root, version, booster, manifest, importance)
    if promote or registry.pointers(root).get("champion") is None:
        registry.set_role(root, "champion", version, "train.py")
    log.info("registered %s: %s", version, json.dumps(metrics["test"], default=str))
    return {"version": version, **manifest}


def main() -> None:
    setup_logging()
    ap = argparse.ArgumentParser()
    ap.add_argument("--promote", action="store_true", help="make this model the champion")
    ap.add_argument("--start-ms", type=int)
    ap.add_argument("--end-ms", type=int)
    a = ap.parse_args()
    cfg = get_config()
    # Pause the stream processor's compaction: it deletes files Feast may be reading.
    lock = Path(cfg.feast.data_dir) / "offline" / TRAINING_LOCK
    lock.touch()
    try:
        out = run(cfg, a.start_ms, a.end_ms, a.promote)
    finally:
        lock.unlink(missing_ok=True)
    print(
        json.dumps(
            {
                "version": out["version"],
                "thresholds": out["thresholds"],
                "test": out["metrics"]["test"],
                "data": out["data"],
            },
            indent=2,
            default=str,
        )
    )


if __name__ == "__main__":
    main()
