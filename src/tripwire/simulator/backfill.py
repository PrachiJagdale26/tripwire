"""Fast-forward history so the batch views and the first training run have data.

Timeline, ending at the moment backfill runs:
  [now - training_hours - 30d, now - training_hours)  profile history, 1 txn/card/day
  [now - training_hours, now)                          live-rate traffic + campaigns
                                                       (the first training window)
Writes the parquet offline store, ground truth (data/ground_truth, never read by the
model), chargeback labels with their arrival times, offline features computed with
the same window code as the stream processor, and seeds the online store + Redis.

Run: python -m tripwire.simulator.backfill [--force]   (make backfill)
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import redis

from tripwire.common.config import Config, get_config
from tripwire.common.feast_store import get_store
from tripwire.common.log import setup_logging
from tripwire.simulator.attacks import ATTACK_TYPES, Campaign
from tripwire.simulator.engine import chargeback_delay_ms
from tripwire.simulator.population import MCC_CODES, MCC_ONLINE, Population, txn_ids
from tripwire.stream.batch_profile import compute_profile
from tripwire.stream.primitives import Primitives
from tripwire.stream.windows import DAY, HOUR, OfflineWindows

VELOCITY_KEYS = [f"txn_{k}_{w}" for w in ("1m", "10m", "1h") for k in ("count", "sum")]

log = logging.getLogger("tripwire.backfill")


def frame(pop: Population, ev: dict[str, np.ndarray], ids: np.ndarray) -> pd.DataFrame:
    cards = ev["card_idx"]
    return pd.DataFrame(
        {
            "txn_id": ids,
            "event_ts_ms": ev["ts_ms"].astype(np.int64),
            "card_id": pop.card_id(cards),
            "account_id": pop.account_id(cards),
            "device_id": pop.device_id(cards, ev["device_slot"]),
            "ip": pop.ip(cards),
            "merchant_id": pop.merchant_id(ev["merchant"]),
            "mcc": MCC_CODES[ev["mcc_idx"]],
            "amount": ev["amount"],
            "lat": np.round(ev["lat"], 4),
            "lon": np.round(ev["lon"], 4),
            "channel": np.where(MCC_ONLINE[ev["mcc_idx"]], "online", "pos"),
        }
    )


def history(
    pop: Population, rng: np.random.Generator, start_ms: int, days: int, rate: float
) -> pd.DataFrame:
    counts = rng.poisson(rate * days, pop.n_cards)
    cards = np.repeat(np.arange(pop.n_cards), counts)
    day = rng.integers(0, days, len(cards))
    hour = (pop.hour_center[cards] + pop.hour_spread[cards] * rng.standard_normal(len(cards))) % 24
    ts = start_ms + day * DAY + (hour * HOUR).astype(np.int64)
    ev = pop.normal_events(rng, cards, ts)
    return frame(pop, ev, txn_ids(rng, len(cards), prefix="h"))


def live_window(
    pop: Population, rng: np.random.Generator, start_ms: int, hours: float, tps: float
) -> pd.DataFrame:
    parts = []
    t = start_ms
    end = start_ms + int(hours * HOUR)
    while t < end:  # one chunk per clock hour so the hour-of-day card mix is right
        chunk_end = min(end, (t // HOUR + 1) * HOUR)
        n = int(rng.poisson(tps * (chunk_end - t) / 1000))
        w = np.cumsum(pop.hour_weights((t // HOUR) % 24 + 0.5))
        cards = np.searchsorted(w, rng.random(n) * w[-1])
        ts = np.sort(rng.integers(t, chunk_end, n))
        parts.append(frame(pop, pop.normal_events(rng, cards, ts), txn_ids(rng, n)))
        t = chunk_end
    return pd.concat(parts, ignore_index=True)


def campaigns(
    cfg: Config, pop: Population, rng: np.random.Generator, start_ms: int, hours: float
) -> tuple[pd.DataFrame, pd.DataFrame]:
    recs: list[dict[str, Any]] = []
    truth: list[dict[str, Any]] = []
    # Attack types take turns every `campaign_every_min`, with a little jitter, so every
    # time split (train / val / test) holds every attack type.
    end = start_ms + int(hours * HOUR)
    types = list(ATTACK_TYPES)
    step = int(cfg.backfill.campaign_every_min * 60_000)
    for i, slot in enumerate(range(start_ms + step // 4, end, step)):
        attack_type = types[i % len(types)]
        params = cfg.attacks[attack_type]
        begin = slot + int(rng.integers(0, step // 4))
        if begin + params.duration_s * 1000 > end:
            break
        camp = Campaign(
            attack_type, params, begin, pop, np.random.default_rng(int(rng.integers(0, 2**31)))
        )
        for now in range(begin + 1000, camp.end_ms + 1, 1000):
            for r in camp.generate(now, 1.0):
                recs.append(r)
                truth.append(
                    {
                        "txn_id": r["txn_id"],
                        "campaign_id": camp.campaign_id,
                        "attack_type": attack_type,
                        "event_ts_ms": r["event_ts_ms"],
                    }
                )
    return pd.DataFrame(recs), pd.DataFrame(truth)


def offline_features(events: pd.DataFrame, emit_from_ms: int) -> dict[str, pd.DataFrame]:
    """Replay events through the shared window code. Columns are collected as lists
    (not one dict per row) so a 6-hour window fits in memory next to the stack."""
    win = OfflineWindows()
    vel_keys = [*VELOCITY_KEYS, "distinct_merchants_1h"]
    vel: dict[str, list] = {k: [] for k in ["card_id", *vel_keys, "event_ts_ms"]}
    dev: dict[str, list] = {"device_id": [], "cards_per_device_24h": [], "event_ts_ms": []}
    cols = ["card_id", "device_id", "merchant_id", "event_ts_ms", "amount"]
    for c, d, m, ts, a in events[cols].itertuples(index=False, name=None):
        v, ndev = win.update(c, d, m, ts, a)
        if ts >= emit_from_ms:
            vel["card_id"].append(c)
            for k in vel_keys:
                vel[k].append(v[k])
            vel["event_ts_ms"].append(ts)
            dev["device_id"].append(d)
            dev["cards_per_device_24h"].append(ndev)
            dev["event_ts_ms"].append(ts)
    vdf = pd.DataFrame(vel)
    vdf["velocity_as_of_ms"] = vdf["event_ts_ms"]
    return {"card_velocity": vdf, "device_graph": pd.DataFrame(dev)}


def with_ts(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["event_timestamp"] = pd.to_datetime(df["event_ts_ms"], unit="ms", utc=True)
    return df.drop(columns=["event_ts_ms"])


def run(cfg: Config, force: bool = False) -> None:
    data = Path(cfg.feast.data_dir)
    off = data / "offline"
    if any((off / "card_profile").glob("profile-*.parquet")) and not force:
        log.info("backfill already present (use --force to rebuild)")
        return
    # Replace only files this job owns: the stream processor lands live-*.parquet in the
    # same directories at the same time, and those must survive a re-run.
    for pattern in (
        "offline/*/backfill*.parquet",
        "offline/card_profile/profile-*.parquet",
        "ground_truth/*backfill*.parquet",
        "labels/*backfill*.parquet",
    ):
        for f in data.glob(pattern):
            f.unlink()
    for d in (off / "transactions", off / "card_profile", data / "ground_truth", data / "labels"):
        d.mkdir(parents=True, exist_ok=True)
    s, b = cfg.simulator, cfg.backfill
    t0 = time.perf_counter()
    pop = Population.build(s.seed, s.n_cards, s.n_merchants, s.normal_new_device_rate)
    rng = np.random.default_rng(s.seed + 100)
    now = int(time.time() * 1000)
    win_start = now - int(b.training_hours * HOUR)
    hist_start = win_start - b.history_days * DAY

    hist = history(pop, rng, hist_start, b.history_days, b.history_rate_per_card_day)
    live = live_window(pop, rng, win_start, b.training_hours, s.tps)
    attack, truth = campaigns(cfg, pop, rng, win_start, b.training_hours)
    window = pd.concat([live, attack], ignore_index=True)
    events = pd.concat([hist, window], ignore_index=True).sort_values(
        "event_ts_ms", kind="stable", ignore_index=True
    )
    n_hist, n_attack = len(hist), len(attack)
    del hist, live, attack  # free memory: ~13M rows of strings
    log.info(
        "generated %d history + %d window txns (%d attack) in %.1fs",
        n_hist,
        len(window),
        n_attack,
        time.perf_counter() - t0,
    )

    with_ts(events).to_parquet(off / "transactions" / "backfill.parquet", index=False)
    truth.to_parquet(data / "ground_truth" / "attacks-backfill.parquet", index=False)
    (data / "backfill.json").write_text(
        json.dumps({"window_start_ms": win_start, "window_end_ms": now, "seed": s.seed}) + "\n"
    )

    # Labels: chargebacks with arrival times (training only uses matured ones).
    attack_of = dict(zip(truth["txn_id"], truth["attack_type"], strict=True))
    w = window.sort_values("event_ts_ms")
    cbs = []
    for tid, card, dev, amt, ts in w[
        ["txn_id", "card_id", "device_id", "amount", "event_ts_ms"]
    ].itertuples(index=False, name=None):
        a = attack_of.get(tid)
        delay = chargeback_delay_ms(rng, cfg, a)
        if delay is not None:
            cbs.append(
                {
                    "txn_id": tid,
                    "card_id": card,
                    "device_id": dev,
                    "amount": amt,
                    "txn_ts_ms": ts,
                    "event_ts_ms": ts + delay,
                    "source": "attack" if a else "dispute",
                }
            )
    labels = pd.DataFrame(cbs)
    labels.to_parquet(data / "labels" / "chargebacks-backfill.parquet", index=False)

    # Offline features (same semantics as the stream processor).
    t1 = time.perf_counter()
    recent = events[events["event_ts_ms"] >= win_start - DAY]
    feats = offline_features(recent, win_start)
    pairs = events.groupby(["card_id", "device_id"], sort=False)["event_ts_ms"].min()
    feats["card_device"] = pairs.rename("device_first_seen_ms").reset_index()
    feats["card_device"]["event_ts_ms"] = feats["card_device"]["device_first_seen_ms"]
    for view, df in feats.items():
        (off / view).mkdir(exist_ok=True)
        with_ts(df).to_parquet(off / view / "backfill.parquet", index=False)
    log.info("offline features in %.1fs", time.perf_counter() - t1)

    # Batch profiles: one snapshot at the window start (for training), one now (serving).
    profiles = {}
    for at in (win_start, now):
        sel = events[(events["event_ts_ms"] > at - 30 * DAY) & (events["event_ts_ms"] <= at)]
        profiles[at] = compute_profile(sel, pd.Timestamp(at, unit="ms", tz="UTC"))
        profiles[at].to_parquet(off / "card_profile" / f"profile-{at // 1000}.parquet", index=False)

    # Seed the online store and the raw primitives so live serving starts warm.
    t2 = time.perf_counter()
    store = get_store(cfg)
    store.write_to_online_store("card_profile_30d", profiles[now])
    store.write_to_online_store("card_device", with_ts(feats["card_device"]))
    last_hour = window[window["event_ts_ms"] >= now - HOUR].sort_values("event_ts_ms")
    for view, key in (("card_velocity", "card_id"), ("device_graph", "device_id")):
        latest = feats[view].sort_values("event_ts_ms").drop_duplicates(key, keep="last")
        latest = latest[latest["event_ts_ms"] >= now - HOUR]
        store.write_to_online_store(view, with_ts(latest))
    prims = Primitives(redis.Redis(host=cfg.redis.host, port=cfg.redis.port), cfg.stream.ttl_s)
    prims.seed_card_devices(list(pairs.index))
    recs = last_hour.to_dict("records")
    for i in range(0, len(recs), 2000):
        prims.apply(recs[i : i + 2000])
    log.info(
        "seeded online store + Redis in %.1fs; total %.1fs",
        time.perf_counter() - t2,
        time.perf_counter() - t0,
    )


def main() -> None:
    setup_logging()
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true")
    run(get_config(), ap.parse_args().force)


if __name__ == "__main__":
    main()
