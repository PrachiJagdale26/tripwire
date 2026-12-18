"""Point-in-time join over the parquet offline store, without Feast's Dask join.

Feast's file offline store merges every entity row with *every* feature row of its key
inside the view's TTL, then filters. Memory grows with (rows per key)^2, and attacks put
thousands of rows on a few keys: six card-testing devices made one hourly chunk an
88.6 M-row merge and the retrainer was OOM-killed at 12.1 GB (results/phase5.md).

This join keeps Feast's rule and does it with `pandas.merge_asof`, O(n log n): for each
entity row and feature view, the newest feature row of the same key whose timestamp is
in [entity_ts - ttl, entity_ts] (both ends inclusive, as in feast/.../dask.py
`_filter_ttl`); none means null. Everything else comes from the Feast registry: views,
join keys, TTLs, source paths, and the on-demand view's own transformation, so the
definitions live in one place. Each source is read with only the needed columns and
rows in [min entity_ts - ttl, max entity_ts].

Unlike Feast, entity rows are never deduplicated: two txns on one key in the same
millisecond both get features. Missing values reach the on-demand transformation as
None, as on the online path.

Checked against Feast on 12,000 real txns from three hours: all 19 features identical,
nulls included, 10.5 s against 127.9 s (`scripts/compare_offline_join.py`,
results/phase5.md).
"""

from __future__ import annotations

import logging
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.dataset as ds
from feast import FeatureStore, FeatureView

log = logging.getLogger(__name__)
TS = "event_timestamp"


def _utc(s: pd.Series) -> pd.Series:
    s = pd.to_datetime(s, utc=True)
    return s.astype("datetime64[ns, UTC]")


def _read_source(
    store: FeatureStore, fv: FeatureView, cols: list[str], lo: pd.Timestamp, hi: pd.Timestamp
) -> pd.DataFrame:
    src = fv.batch_source
    path = Path(src.path)
    if not path.is_absolute():
        path = Path(store.repo_path) / path
    ts = src.timestamp_field
    if not path.resolve().is_dir() or not any(path.resolve().glob("*.parquet")):
        log.warning("no offline data for %s at %s: features will be null", fv.name, path)
        return pd.DataFrame(
            {c: pd.Series(dtype="object") for c in cols}
            | {"_feature_ts": pd.Series(dtype="datetime64[ns, UTC]")}
        )
    dataset = ds.dataset(str(path.resolve()), format="parquet")
    flt = ds.field(ts) <= hi
    if fv.ttl and fv.ttl.total_seconds():
        flt = flt & (ds.field(ts) >= lo - fv.ttl)
    df = dataset.to_table(columns=[*cols, ts], filter=flt).to_pandas()
    return df.rename(columns={ts: "_feature_ts"})


def _join_view(
    store: FeatureStore, out: pd.DataFrame, fv: FeatureView, names: list[str]
) -> pd.DataFrame:
    keys = [c.name for c in fv.entity_columns]
    lo, hi = out[TS].min(), out[TS].max()
    src = _read_source(store, fv, [*keys, *names], lo, hi)
    src["_feature_ts"] = _utc(src["_feature_ts"])
    src = src.sort_values("_feature_ts", kind="stable")
    tol = fv.ttl if fv.ttl and fv.ttl.total_seconds() else None
    joined = pd.merge_asof(
        out.sort_values(TS, kind="stable"),
        src,
        left_on=TS,
        right_on="_feature_ts",
        by=keys,
        direction="backward",
        allow_exact_matches=True,
        tolerance=tol,
    )
    return joined.drop(columns="_feature_ts")


def point_in_time_join(
    store: FeatureStore, entity_df: pd.DataFrame, features: list[str]
) -> pd.DataFrame:
    """entity_df: join keys, `event_timestamp` (the as-of time) and any request columns.
    features: "view:feature" references, as for get_historical_features. Returns the
    entity columns plus one column per feature (short names), in entity_df's order."""
    t0 = time.perf_counter()
    wanted: dict[str, list[str]] = defaultdict(list)
    for ref in features:
        view, name = ref.split(":")
        wanted[view].append(name)

    odfvs = {v: store.get_on_demand_feature_view(v) for v in wanted if _is_odfv(store, v)}
    # Inputs the on-demand views need from regular views.
    needed: dict[str, list[str]] = defaultdict(list)
    for view, names in wanted.items():
        if view not in odfvs:
            needed[view] += names
    for odfv in odfvs.values():
        for proj in odfv.source_feature_view_projections.values():
            needed[proj.name] += [f.name for f in proj.features]

    out = entity_df.reset_index(drop=True).copy()
    out["_entity_row"] = range(len(out))
    out[TS] = _utc(out[TS])
    for view, names in needed.items():
        fv = store.get_feature_view(view)
        names = list(dict.fromkeys(n for n in names if n not in out.columns))
        if names:
            out = _join_view(store, out, fv, names)
    out = out.sort_values("_entity_row").reset_index(drop=True)

    for odfv in odfvs.values():
        inputs = {
            c: [None if pd.isna(v) else v for v in out[c].tolist()] for c in _odfv_inputs(odfv, out)
        }
        result = odfv.feature_transformation.udf(inputs)
        for name in wanted[odfv.name]:
            out[name] = pd.Series(result[name], dtype="float64")

    keep = [c for c in entity_df.columns] + [n for v in wanted.values() for n in v]
    log.info("joined %d rows in %.1fs (merge_asof)", len(out), time.perf_counter() - t0)
    return out[list(dict.fromkeys(keep))]


def _is_odfv(store: FeatureStore, name: str) -> bool:
    try:
        store.get_on_demand_feature_view(name)
        return True
    except Exception:  # noqa: BLE001 - Feast raises its own not-found error types
        return False


def _odfv_inputs(odfv: Any, out: pd.DataFrame) -> list[str]:
    cols = [f.name for p in odfv.source_feature_view_projections.values() for f in p.features]
    cols += [f.name for s in odfv.source_request_sources.values() for f in s.schema]
    return [c for c in dict.fromkeys(cols) if c in out.columns]
