"""Train, pick thresholds, evaluate, register.

    python -m tripwire.training.train [--promote] [--start-ms ..] [--end-ms ..]   (make train)
    ... --embeddings   adds the card sequence features (Phase 6; make embeddings first)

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
from tripwire.embeddings import model as embeddings
from tripwire.model import registry
from tripwire.model.explain import shap_values
from tripwire.model.features import (
    CATEGORICAL,
    feast_features,
    model_features,
    monotone_constraints,
)
from tripwire.model.policy import decide, fraud_cost
from tripwire.model.thresholds import search
from tripwire.monitoring.drift import DRIFT_FEATURES, reference
from tripwire.stream.sinks import reading_offline_store
from tripwire.stream.windows import HOUR
from tripwire.training import evaluate
from tripwire.training.dataset import Dataset, build, load_analyst_labels, window_bounds

log = logging.getLogger("tripwire.train")
# Bump when a feature definition changes (a TTL, a transformation): the cached backfill
# dataset is keyed on it. v2: card_device no longer expires (results/phase6.md).
DATASET_SCHEMA = 2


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
        monotone_constraints=monotone_constraints(list(x.columns)),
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


def cached_build(
    cfg: Config, start: int, end: int, cutoff: int, gru: embeddings.NumpyGRU | None = None
) -> Dataset:
    """The backfill window's dataset, built once: its labels are final (no chargeback
    pending), so the 10-minute Feast join need not be repeated by every retrain."""
    feats = model_features(gru)
    key = f"v{DATASET_SCHEMA}-{start}-{end}-{cfg.training.negative_sample_rate}-{len(feats)}"
    if gru is not None:
        key += f"-{gru.version}"
    path = Path(cfg.feast.data_dir) / "cache" / f"dataset-{key}.parquet"
    if path.exists():
        df = pd.read_parquet(path)
        stats = json.loads(path.with_suffix(".json").read_text())
        log.info("dataset from cache %s", path.name)
        meta = df[[c for c in df.columns if c.startswith("meta__")]]
        meta = meta.rename(columns=lambda c: c.removeprefix("meta__"))
        x = df[feats].copy()
        return Dataset(x, meta, (start, end), cutoff, {**stats, "cached": True})
    ds = build(cfg, start, end, cutoff, gru=gru)
    if ds.stats["labels_pending_at_cutoff"] == 0:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        meta = ds.meta.reset_index(drop=True).add_prefix("meta__")  # x has "amount" too
        pd.concat([ds.x.reset_index(drop=True), meta], axis=1).to_parquet(tmp, index=False)
        path.with_suffix(".json").write_text(json.dumps(ds.stats))
        tmp.rename(path)
    return ds


def add_live(base: Dataset, live: Dataset) -> Dataset:
    x = pd.concat([base.x, live.x], ignore_index=True)
    meta = pd.concat([base.meta, live.meta], ignore_index=True)
    stats = {**base.stats, "live": live.stats, "live_window_ms": list(live.window)}
    return Dataset(x, meta, base.window, live.label_cutoff_ms, stats)


def run(
    cfg: Config,
    start_ms: int | None,
    end_ms: int | None,
    promote: bool,
    live_ms: tuple[int, int] | None = None,
    role: str | None = None,
    gru: embeddings.NumpyGRU | None = None,
) -> dict[str, Any]:
    """Train on the backfill window, plus (retrain) a recent live window.

    Splits stay on the backfill window: val (early stopping, thresholds) and test
    (regression report) have final labels. Live rows only ever join the training split;
    how well the model does on live traffic is measured in shadow, against what it sees.
    """
    t0 = time.perf_counter()
    wstart, wend = window_bounds(cfg)
    start, end = start_ms or wstart, end_ms or wend
    cutoff = int(time.time() * 1000)
    ds = cached_build(cfg, start, end, cutoff, gru)
    masks = split(ds, cfg)
    if live_ms:
        live = build(
            cfg,
            live_ms[0],
            live_ms[1],
            cutoff,
            seed=1,
            analyst=load_analyst_labels(cfg, cutoff),
            mature_before_ms=cutoff - int(cfg.labels.maturity_s * 1000),
            gru=gru,
        )
        n_base = len(ds.meta)
        ds = add_live(ds, live)
        is_live = np.arange(len(ds.meta)) >= n_base
        masks = {k: np.r_[m, np.zeros(len(live.meta), bool)] for k, m in masks.items()}
        masks["train"] = masks["train"] | is_live
    # PSI baseline: the traffic this model was fit to. A retrained model is compared with
    # the recent live window, so the attack it was retrained on is not "drift" any more.
    ref = is_live if live_ms else masks["test"]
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
    features = model_features(gru)
    importance = {
        "gain": dict(
            zip(features, booster.feature_importance("gain").round(1).tolist(), strict=True)
        ),
        "mean_abs_shap_test": dict(
            zip(features, np.abs(contrib[:, :-1]).mean(axis=0).round(4).tolist(), strict=True)
        ),
    }
    version = registry.new_version()
    manifest = {
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "git_commit": git_commit(),
        "algorithm": "lightgbm",
        "lightgbm_version": lgb.__version__,
        "features": features,
        "feast_features": feast_features(gru),
        "embedding_version": gru.version if gru is not None else None,
        "categorical": CATEGORICAL,
        "monotone_constraints": dict(zip(features, monotone_constraints(features), strict=True)),
        "params": cfg.training.params,
        "best_iteration": booster.best_iteration,
        "data": {
            "dataset_schema": DATASET_SCHEMA,
            "window_start_ms": start,
            "window_end_ms": end,
            "label_cutoff_ms": cutoff,
            "label_source": "chargebacks arrived by label_cutoff (attack + dispute)"
            + ("; live window: + analyst verdicts, unlabelled only if matured" if live_ms else ""),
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
        "drift_reference": reference(
            {
                **{
                    f: ds.x[f][ref].to_numpy(dtype="float64")
                    for f in DRIFT_FEATURES
                    if f != "score"
                },
                "score": scores[ref],
            },
            sw[ref],
        ),
        "drift_reference_rows": "live window" if live_ms else "test split",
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
    elif role:
        registry.set_role(root, role, version, "train.py")
    log.info("registered %s: %s", version, json.dumps(metrics["test"], default=str))
    return {"version": version, **manifest}


def main() -> None:
    setup_logging()
    ap = argparse.ArgumentParser()
    ap.add_argument("--promote", action="store_true", help="make this model the champion")
    ap.add_argument("--start-ms", type=int)
    ap.add_argument("--end-ms", type=int)
    ap.add_argument("--live-minutes", type=float, help="also train on the last N minutes live")
    ap.add_argument("--live-until", help="end the live window here (ISO time), not now")
    ap.add_argument("--role", choices=["challenger"], help="register under this role")
    ap.add_argument("--embeddings", action="store_true", help="add card sequence features")
    a = ap.parse_args()
    cfg = get_config()
    gru = None
    if a.embeddings:
        gru = embeddings.load(Path(cfg.training.models_dir) / "embeddings")
        if gru is None:
            raise SystemExit("no embedding model: run make embeddings first")
    # Compact once, then hold off the stream processor's compaction while Feast reads.
    with reading_offline_store(Path(cfg.feast.data_dir) / "offline"):
        now = int(time.time() * 1000)
        until = int(pd.Timestamp(a.live_until).timestamp() * 1000) if a.live_until else now
        live = (until - int(a.live_minutes * 60_000), until) if a.live_minutes else None
        out = run(cfg, a.start_ms, a.end_ms, a.promote, live, a.role, gru)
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
