"""Point-in-time join rules (Feast's, done with merge_asof): inclusive TTL window,
newest row wins, nothing from the future, null when nothing qualifies."""

from datetime import timedelta
from types import SimpleNamespace

import pandas as pd

from tripwire.features.offline_join import _join_view

T0 = pd.Timestamp("2026-12-18 10:00", tz="UTC")


def ts(minutes: float) -> pd.Timestamp:
    return T0 + pd.Timedelta(minutes=minutes)


def view(tmp_path, rows: list[dict], ttl_min: int = 60) -> SimpleNamespace:
    d = tmp_path / "card_velocity"
    d.mkdir()
    # two files, as live landing + compacted files would be
    pd.DataFrame(rows[:2]).to_parquet(d / "a.parquet")
    pd.DataFrame(rows[2:]).to_parquet(d / "b.parquet")
    return SimpleNamespace(
        entity_columns=[SimpleNamespace(name="card_id")],
        ttl=timedelta(minutes=ttl_min),
        batch_source=SimpleNamespace(path=str(d), timestamp_field="event_timestamp"),
    )


def test_join_rules(tmp_path):
    rows = [
        {"card_id": "a", "event_timestamp": ts(0), "n": 1},
        {"card_id": "a", "event_timestamp": ts(10), "n": 2},
        {"card_id": "a", "event_timestamp": ts(30), "n": 3},  # after some entity rows
        {"card_id": "b", "event_timestamp": ts(0), "n": 9},
    ]
    fv = view(tmp_path, rows)
    ent = pd.DataFrame(
        {
            "card_id": ["a", "a", "a", "a", "b", "b", "c"],
            "event_timestamp": [ts(5), ts(10), ts(10), ts(29), ts(60), ts(60.01), ts(5)],
        }
    )
    ent["_entity_row"] = range(len(ent))
    store = SimpleNamespace(repo_path=str(tmp_path))
    out = _join_view(store, ent, fv, ["n"]).sort_values("_entity_row")
    got = out["n"].tolist()
    assert got[0] == 1  # newest at or before 10:05
    assert got[1] == 2 and got[2] == 2  # exact timestamp is included; no entity dedup
    assert got[3] == 2  # the 10:30 row is in the future
    assert got[4] == 9  # exactly ttl old: still valid (inclusive)
    assert pd.isna(got[5])  # just past the ttl
    assert pd.isna(got[6])  # key never seen


def test_card_device_rows_never_expire():
    """A first-seen fact must not expire offline while Redis keeps serving it."""
    from tripwire.features.common import TTL_CARD_DEVICE

    assert TTL_CARD_DEVICE.total_seconds() == 0
