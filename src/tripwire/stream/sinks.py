"""Feast push buffer (micro-batched, latest row per entity) and parquet landing."""

from __future__ import annotations

import contextlib
import fcntl
import logging
import os
import time
import uuid
from collections import defaultdict
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd
from feast import FeatureStore
from feast.data_source import PushMode
from prometheus_client import Gauge, Histogram

PUSH_SECONDS = Histogram(
    "tripwire_feature_push_seconds",
    "store.push() latency per batch",
    ["view"],
    buckets=(0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
)
PUSH_ROWS = Histogram(
    "tripwire_feature_push_rows",
    "Rows per push batch",
    ["view"],
    buckets=(1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000),
)
FRESHNESS = Gauge(
    "tripwire_feature_view_latest_event_ts_seconds",
    "Latest event timestamp pushed to the online store",
    ["view"],
)

ENTITY_KEYS = {
    "card_velocity": ("card_id",),
    "device_graph": ("device_id",),
    "card_device": ("card_id", "device_id"),
    "card_embedding": ("card_id",),
}


def to_frame(rows: list[dict[str, Any]]) -> pd.DataFrame:
    df = pd.DataFrame(rows)
    df["event_timestamp"] = pd.to_datetime(df.pop("event_ts_ms"), unit="ms", utc=True)
    return df


class PushBuffer:
    """Keeps only the latest row per entity key and pushes every interval."""

    def __init__(self, store: FeatureStore, interval_ms: int) -> None:
        self.store = store
        self.interval = interval_ms / 1000
        self.rows: dict[str, dict[tuple[str, ...], dict[str, Any]]] = defaultdict(dict)
        self.last = time.monotonic()

    def add(self, view: str, row: dict[str, Any]) -> None:
        key = tuple(row[k] for k in ENTITY_KEYS[view])
        cur = self.rows[view].get(key)
        if cur is None or row["event_ts_ms"] >= cur["event_ts_ms"]:
            self.rows[view][key] = row

    def due(self) -> bool:
        return time.monotonic() - self.last >= self.interval

    def flush(self) -> None:
        self.last = time.monotonic()
        for view, rows in self.rows.items():
            if not rows:
                continue
            df = to_frame(list(rows.values()))
            start = time.perf_counter()
            self.store.push(f"{view}_push", df, to=PushMode.ONLINE)
            PUSH_SECONDS.labels(view).observe(time.perf_counter() - start)
            PUSH_ROWS.labels(view).observe(len(df))
            FRESHNESS.labels(view).set(df["event_timestamp"].max().timestamp())
        self.rows.clear()


class ParquetSink:
    """Appends rows per dataset and writes one parquet file per dataset per interval."""

    def __init__(self, root: Path, interval_s: float) -> None:
        self.root = root
        self.interval = interval_s
        self.rows: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self.last = time.monotonic()

    def add(self, dataset: str, row: dict[str, Any]) -> None:
        self.rows[dataset].append(row)

    def due(self) -> bool:
        return time.monotonic() - self.last >= self.interval

    def flush(self) -> int:
        self.last = time.monotonic()
        written = 0
        for dataset, rows in self.rows.items():
            if not rows:
                continue
            out = self.root / dataset
            out.mkdir(parents=True, exist_ok=True)
            name = f"live-{int(time.time())}-{uuid.uuid4().hex[:6]}.parquet"
            tmp = out / f".{name}.tmp"  # atomic, as in compaction: no half-written reads
            to_frame(rows).to_parquet(tmp, index=False)
            os.replace(tmp, out / name)
            written += len(rows)
        self.rows.clear()
        return written


TRAINING_LOCK = ".training.lock"
MERGED_MAX_BYTES = 200 * 2**20
LOCK_STALE_S = 3 * 3600


def training_active(root: Path) -> bool:
    """True while a training run or replay is reading the store (a fresh lock file)."""
    now = time.time()
    return any(now - f.stat().st_mtime < LOCK_STALE_S for f in root.glob(f"{TRAINING_LOCK}*"))


@contextlib.contextmanager
def reading_offline_store(root: Path) -> Iterator[None]:
    """Hold off the stream processor's compaction while Feast reads the files, after
    compacting once ourselves: Feast re-reads every file per join, so a compact store
    makes the read faster (results/phase4.md, phase5.md)."""
    lock = root / f"{TRAINING_LOCK}.{os.getpid()}"
    lock.touch()
    try:
        merged = compact(root, ignore_locks=True)
        if merged:
            logging.getLogger(__name__).info("compacted before reading: %s", merged)
        yield
    finally:
        lock.unlink(missing_ok=True)


def compact(root: Path, min_age_s: float = 60, ignore_locks: bool = False) -> dict[str, int]:
    """Merge each dataset's small live-*.parquet files into one live-c-*.parquet.

    Feast's file offline store reads every file on every join, and the sink adds one per
    dataset every 30 s, so join time grew with uptime (results/phase3.md). The merged file
    is written under a temporary name and renamed before the inputs are deleted; a reader
    in between may see a row twice, which the point-in-time join tolerates (same values).
    """
    merged: dict[str, int] = {}
    if not ignore_locks and training_active(root):
        return merged
    # One compactor at a time across processes (stream processor, train, replay share
    # the directory through a bind mount on one host).
    with open(root / ".compact.lock", "w") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX)
        return _compact(root, min_age_s, merged)


def _compact(root: Path, min_age_s: float, merged: dict[str, int]) -> dict[str, int]:
    cutoff = time.time() - min_age_s
    for d in sorted(p for p in root.iterdir() if p.is_dir()):
        # small files plus earlier merges below MERGED_MAX_BYTES (tiered: big ones stay)
        files = sorted(
            f
            for f in d.glob("live-*.parquet")
            if f.stat().st_mtime < cutoff
            and (not f.name.startswith("live-c-") or f.stat().st_size < MERGED_MAX_BYTES)
        )
        if len(files) < 2:
            continue
        df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
        stamps = [f.name.removeprefix("live-c-").removeprefix("live-").split("-") for f in files]
        first, last = min(x[0] for x in stamps), max(x[-2] if len(x) > 2 else x[0] for x in stamps)
        out = d / f"live-c-{first}-{last}-{uuid.uuid4().hex[:6]}.parquet"
        tmp = d / f".{out.name}.tmp"  # dot-files are skipped by Feast's directory scan
        df.to_parquet(tmp, index=False)
        os.replace(tmp, out)
        for f in files:
            f.unlink()
        merged[d.name] = len(files)
    return merged
