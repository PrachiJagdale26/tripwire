import random

import numpy as np
import pandas as pd
import pytest

from tripwire.features.on_demand import hour_gap, txn_derived_row
from tripwire.stream.batch_profile import compute_profile
from tripwire.stream.windows import DAY, HLL_BUCKET_MS, HOUR, OfflineWindows


def brute(events, i):
    c, _, _, ts, _ = events[i]
    mine = [e for e in events[: i + 1] if e[0] == c]
    out = {}
    for name, span in (("1m", 60_000), ("10m", 600_000), ("1h", HOUR)):
        sel = [e for e in mine if ts - span < e[3] <= ts]
        out[f"txn_count_{name}"] = len(sel)
        out[f"txn_sum_{name}"] = round(sum(e[4] for e in sel), 2)
    b = ts // HLL_BUCKET_MS
    out["distinct_merchants_1h"] = len({e[2] for e in mine if b - 6 < e[3] // HLL_BUCKET_MS <= b})
    return out


def test_offline_windows_match_brute_force():
    rnd = random.Random(1)
    ts, events = 0, []
    for _ in range(1500):
        ts += rnd.randint(0, 40_000)
        events.append(
            (
                f"c{rnd.randint(0, 5)}",
                "d1",
                f"m{rnd.randint(0, 30)}",
                ts,
                round(rnd.uniform(1, 100), 2),
            )
        )
    win = OfflineWindows()
    for i, (c, d, m, t, a) in enumerate(events):
        vel, _ = win.update(c, d, m, t, a)
        assert vel == brute(events, i), i


def test_device_cards_reset_after_idle_day():
    win = OfflineWindows()
    assert win.update("c1", "d", "m", 0, 1.0)[1] == 1
    assert win.update("c2", "d", "m", HOUR, 1.0)[1] == 2
    assert win.update("c3", "d", "m", HOUR + DAY - 1, 1.0)[1] == 3, "activity keeps it alive"
    assert win.update("c4", "d", "m", HOUR + 2 * DAY, 1.0)[1] == 1, "idle 24h: reset"


def test_profile_circular_hours_and_top_mccs():
    ts = [23 * HOUR, 1 * HOUR, 23 * HOUR + DAY, 1 * HOUR + DAY]
    df = pd.DataFrame(
        {
            "card_id": ["c"] * 4,
            "amount": [10.0, 20.0, 30.0, 40.0],
            "mcc": [5411, 5411, 5812, 4121],
            "event_ts_ms": ts,
        }
    )
    p = compute_profile(df, pd.Timestamp("2026-01-01", tz="UTC")).iloc[0]
    assert min(p.active_hour_mean, 24 - p.active_hour_mean) < 0.01, "mean of 23h and 1h is 0h"
    assert p.active_hour_std == pytest.approx(1.0, abs=0.05)
    assert p.amt_mean == 25.0 and p.txn_count_30d == 4
    assert p.top_mcc_1 == 5411 and {p.top_mcc_2, p.top_mcc_3} == {5812, 4121}


def test_profile_pads_missing_mccs():
    df = pd.DataFrame({"card_id": ["c"], "amount": [5.0], "mcc": [5411], "event_ts_ms": [0]})
    p = compute_profile(df, pd.Timestamp("2026-01-01", tz="UTC")).iloc[0]
    assert (p.top_mcc_2, p.top_mcc_3, p.amt_std) == (-1, -1, 0.0)


def test_hour_gap_wraps():
    assert hour_gap(23.5, 0.5) == 1.0 and hour_gap(12, 0) == 12


def test_on_demand_row():
    ts = 14 * HOUR
    r = txn_derived_row(90.0, ts, 30.0, 10.0, 14.0, 2.0, ts - DAY)
    assert r == {
        "amount_ratio": 3.0,
        "amount_zscore": 6.0,
        "hour_deviation": 0.0,
        "is_new_device": 0,
    }
    assert txn_derived_row(90.0, ts, 30.0, 10.0, 14.0, 2.0, None)["is_new_device"] == 1
    # new = first seen on this card less than 24h before the txn (or by the txn itself)
    for first_seen, new in [(ts, 1), (ts - HOUR, 1), (ts - DAY + 1, 1), (ts - DAY, 0)]:
        assert txn_derived_row(90.0, ts, 30.0, 10.0, 14.0, 2.0, first_seen)["is_new_device"] == new
    missing = txn_derived_row(90.0, ts, None, None, None, None, None)
    assert missing["amount_ratio"] is None and missing["hour_deviation"] is None
    assert np.isfinite(txn_derived_row(5.0, ts, 30.0, 0.0, 14.0, 0.0, None)["hour_deviation"])
