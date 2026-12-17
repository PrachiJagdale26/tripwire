"""Phase 2 acceptance: simulator + stream processor + Feast, against the running stack.

Needs `make up` and `make backfill`. The `attacks` topic is read here only as the
evaluator's ground truth; no model or feature ever reads it.
"""

import json
import statistics
import subprocess
import time
import uuid
from pathlib import Path

import httpx
import pandas as pd
import pytest
import redis
from confluent_kafka import Consumer, Producer, TopicPartition

from tripwire.common.config import get_config
from tripwire.common.feast_store import get_store

pytestmark = pytest.mark.integration
PROM = "http://localhost:9090"
SIM = "http://localhost:8001"
DATA = Path("data")


@pytest.fixture(scope="module")
def cfg():
    get_config.cache_clear()
    return get_config()


@pytest.fixture(scope="module")
def store(cfg):
    return get_store(cfg)


def prom_value(query: str) -> float | None:
    result = prom(query)
    return float(result[0]["value"][1]) if result else None


def prom(query: str) -> list[dict]:
    return httpx.get(f"{PROM}/api/v1/query", params={"query": query}, timeout=5).json()["data"][
        "result"
    ]


def tail_consumer(cfg, topic: str) -> Consumer:
    c = Consumer(
        {
            "bootstrap.servers": cfg.kafka.bootstrap,
            "group.id": f"test-{uuid.uuid4()}",
            "enable.auto.commit": False,
        }
    )
    parts = c.list_topics(topic, timeout=10).topics[topic].partitions
    tps = []
    for p in parts:
        _, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        tps.append(TopicPartition(topic, p, high))
    c.assign(tps)
    return c


def drain(c: Consumer, seconds: float) -> list:
    out, end = [], time.time() + seconds
    while time.time() < end:
        out += [m for m in c.consume(500, timeout=0.5) if not m.error()]
    return out


def test_stream_keeps_up_with_simulator():
    # Rates are 1-minute windows: after a restart or catch-up they need a minute to settle.
    for _ in range(18):
        produced = float(prom("sum(rate(tripwire_sim_events_total[1m]))")[0]["value"][1])
        consumed = float(
            prom('sum(rate(tripwire_stream_events_total{topic="transactions",result="ok"}[1m]))')[
                0
            ]["value"][1]
        )
        lag = float(prom("sum(tripwire_consumer_lag_messages)")[0]["value"][1])
        if consumed == pytest.approx(produced, rel=0.05) and lag < 500:
            break
        time.sleep(5)
    assert produced > 150
    assert consumed == pytest.approx(produced, rel=0.05)
    assert lag < 500


def test_parquet_landing():
    for ds in ("transactions", "card_velocity", "device_graph"):
        files = list((DATA / "offline" / ds).glob("live-*.parquet"))
        assert files, ds
        df = pd.read_parquet(max(files, key=lambda f: f.stat().st_mtime))
        assert len(df) > 0 and "event_timestamp" in df


def test_malformed_goes_to_dlq(cfg):
    c = tail_consumer(cfg, "transactions.dlq")
    p = Producer({"bootstrap.servers": cfg.kafka.bootstrap})
    marker = f"garbage-{uuid.uuid4().hex}".encode()
    p.produce("transactions", marker)
    p.produce("transactions", json.dumps({"txn_id": "x", "amount": "lots"}).encode())
    p.flush(5)
    msgs = drain(c, 8)
    values = {m.value(): dict(m.headers() or []) for m in msgs}
    assert marker in values
    assert values[marker]["error"].startswith(b"not JSON")


def test_chargeback_feeds_bloom(cfg):
    device = f"dtest-{uuid.uuid4().hex[:8]}"
    p = Producer({"bootstrap.servers": cfg.kafka.bootstrap})
    p.produce(
        "chargebacks",
        json.dumps(
            {
                "txn_id": "t-test",
                "card_id": "c-test",
                "device_id": device,
                "amount": 10.0,
                "event_ts_ms": 0,
                "chargeback_ts_ms": int(time.time() * 1000),
                "source": "test",
            }
        ).encode(),
    )
    p.flush(5)
    r = redis.Redis(host=cfg.redis.host, port=cfg.redis.port)
    for _ in range(20):
        if r.execute_command("BF.EXISTS", "fp:bf:compromised_devices", device):
            break
        time.sleep(0.5)
    else:
        pytest.fail("device never reached the Bloom filter")
    assert r.ttl("fp:bf:compromised_devices") > 0, "bloom has a TTL"


@pytest.fixture(scope="module")
def attack_run(cfg):
    """Launch three campaigns, capture their txns plus a sample of normal txns."""
    txc, gtc = tail_consumer(cfg, "transactions"), tail_consumer(cfg, "attacks")
    started = time.time()
    for kind, body in [
        ("card_testing", {"duration_s": 40, "rate_per_s": 40}),
        ("mule_ring", {"duration_s": 40, "rate_per_s": 12}),
        ("account_takeover", {"duration_s": 40, "rate_per_s": 3}),
    ]:
        assert httpx.post(f"{SIM}/attacks/{kind}", json=body, timeout=5).status_code == 200
    txns = [json.loads(m.value()) for m in drain(txc, 30)]
    truth = {
        json.loads(m.value())["txn_id"]: json.loads(m.value())["attack_type"] for m in drain(gtc, 2)
    }
    time.sleep(1)  # let the last push batch land
    return {"txns": txns, "truth": truth, "started": started}


def report(attack, feature, attack_value, normal_value, how):
    """Printed with `pytest -s` so results/ can quote a run log, never an estimate."""
    print(
        f"SEPARATION {attack} {feature}: "
        f"attack={attack_value:.3f} normal={normal_value:.3f} ({how})"
    )


def online(store, rows, feats):
    return pd.DataFrame(store.get_online_features(features=feats, entity_rows=rows).to_dict())


def by_type(run, kind):
    return [t for t in run["txns"] if run["truth"].get(t["txn_id"]) == kind]


def normals(run, n=300):
    return [t for t in run["txns"] if t["txn_id"] not in run["truth"]][:n]


def test_card_testing_raises_velocity_and_merchant_spread(store, attack_run):
    attack = by_type(attack_run, "card_testing")
    assert len(attack) > 500
    feats = ["card_velocity:txn_count_10m", "card_velocity:distinct_merchants_1h"]
    a = online(store, [{"card_id": c} for c in {t["card_id"] for t in attack}], feats)
    n = online(store, [{"card_id": t["card_id"]} for t in normals(attack_run)], feats)
    # Separation, not a fixed ratio: the hot population makes normal cards busy too.
    for f in ("distinct_merchants_1h", "txn_count_10m"):
        report("card_testing", f, a[f].median(), n[f].quantile(0.95), "median vs normal p95")
        assert a[f].median() > n[f].quantile(0.95), (f, a[f].median(), n[f].quantile(0.95))


def test_mule_ring_raises_cards_per_device(store, attack_run):
    attack = by_type(attack_run, "mule_ring")
    feats = ["device_graph:cards_per_device_24h"]
    a = online(store, [{"device_id": d} for d in {t["device_id"] for t in attack}], feats)
    n = online(store, [{"device_id": t["device_id"]} for t in normals(attack_run)], feats)
    report(
        "mule_ring",
        "cards_per_device_24h",
        a["cards_per_device_24h"].min(),
        n["cards_per_device_24h"].quantile(0.99),
        "attack min vs normal p99",
    )
    assert a["cards_per_device_24h"].min() >= 20
    assert n["cards_per_device_24h"].quantile(0.99) <= 3


def test_account_takeover_flags_new_device_and_amount(store, attack_run):
    attack = by_type(attack_run, "account_takeover")
    assert attack
    feats = ["txn_derived:is_new_device", "txn_derived:amount_zscore", "card_profile_30d:amt_mean"]

    def rows(ts):
        return [
            {
                "card_id": t["card_id"],
                "device_id": t["device_id"],
                "amount": t["amount"],
                "txn_ts_ms": t["event_ts_ms"],
            }
            for t in ts
        ]

    a = online(store, rows(attack), feats)
    n = online(store, rows(normals(attack_run)), feats)
    report(
        "account_takeover",
        "is_new_device",
        a["is_new_device"].mean(),
        n["is_new_device"].mean(),
        "share true",
    )
    report(
        "account_takeover",
        "amount_zscore",
        statistics.median(a["amount_zscore"]),
        statistics.median(n["amount_zscore"].abs()),
        "median vs normal median |z|",
    )
    assert a["amt_mean"].notna().all(), "victims have a batch profile from the backfill"
    assert a["is_new_device"].mean() > 0.9
    assert n["is_new_device"].mean() < 0.1, "normal txns come from known devices"
    assert statistics.median(a["amount_zscore"]) > 5 * max(
        1, statistics.median(n["amount_zscore"].abs())
    )


def test_attack_launch_annotated(cfg, attack_run):
    found = httpx.get(
        f"{cfg.grafana.url}/api/annotations",
        auth=cfg.grafana.auth,
        timeout=5,
        params={"tags": ["tripwire", "attack"], "from": int(attack_run["started"] * 1000) - 5000},
    ).json()
    kinds = {t for a in found for t in a["tags"]}
    assert {"card_testing", "mule_ring", "account_takeover"} <= kinds


def test_backfill_point_in_time(store):
    """Joining at T-1ms gives the state after the card's previous txn: never the txn itself."""
    vel = pd.read_parquet(DATA / "offline" / "card_velocity" / "backfill.parquet")
    vel = vel.sort_values("event_timestamp", kind="stable")
    vel["n"] = vel.groupby("card_id").cumcount()
    first = vel[vel["n"] == 0].set_index("card_id")
    second = vel[vel["n"] == 1].sample(200, random_state=0).reset_index(drop=True)
    second = second[
        second["event_timestamp"] > first.loc[second["card_id"], "event_timestamp"].to_numpy()
    ].reset_index(drop=True)
    feats = [
        "card_velocity:txn_count_1h",
        "card_velocity:velocity_as_of_ms",
        "card_profile_30d:amt_mean",
    ]

    def join(ts: pd.Series) -> pd.DataFrame:
        ent = pd.DataFrame({"card_id": second["card_id"], "event_timestamp": ts})
        out = store.get_historical_features(ent, features=feats).to_df()
        return ent.merge(out, on=["card_id", "event_timestamp"], how="left")

    at = join(second["event_timestamp"])
    before = join(second["event_timestamp"] - pd.Timedelta(milliseconds=1))
    assert (at["txn_count_1h"].to_numpy() == second["txn_count_1h"].to_numpy()).all()
    prev = first.loc[second["card_id"]]
    gap = second["event_timestamp"] - prev["event_timestamp"].reset_index(drop=True)
    within_ttl = (gap < pd.Timedelta(hours=2)).to_numpy()  # card_velocity ttl
    got = before["txn_count_1h"].to_numpy()
    assert (got[within_ttl] == prev["txn_count_1h"].to_numpy()[within_ttl]).all(), (
        "T-1ms = previous txn's state"
    )
    assert before["txn_count_1h"][~within_ttl].isna().all(), "older than the view TTL: no value"
    t_ms = second["event_timestamp"].astype("int64").to_numpy() // 1_000_000
    asof = before["velocity_as_of_ms"].to_numpy()[within_ttl]
    assert (asof < t_ms[within_ttl]).all(), "the txn itself never leaks into its own row"
    assert at["amt_mean"].notna().mean() > 0.95, "training rows get the window-start profile"


def test_stall_alert_fires_and_clears():
    subprocess.run(["docker", "compose", "pause", "stream-processor"], check=True)
    try:
        deadline = time.time() + 150
        while time.time() < deadline:
            alerts = httpx.get(f"{PROM}/api/v1/alerts", timeout=5).json()["data"]["alerts"]
            if any(
                a["labels"]["alertname"] == "FeatureViewStale" and a["state"] == "firing"
                for a in alerts
            ):
                break
            time.sleep(5)
        else:
            pytest.fail("FeatureViewStale never fired")
    finally:
        subprocess.run(["docker", "compose", "unpause", "stream-processor"], check=True)
    deadline = time.time() + 180
    while time.time() < deadline:  # series are absent until the first scrape after unpause
        lag = prom_value("sum(tripwire_consumer_lag_messages)")
        age = prom_value(
            'time() - tripwire_feature_view_latest_event_ts_seconds{view="card_velocity"}'
        )
        if lag is not None and age is not None and lag < 500 and age < 15:
            return
        time.sleep(5)
    pytest.fail("stream processor did not catch up after unpause")
