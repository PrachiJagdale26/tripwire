"""Phase 4: analyst queue, label mapping, parquet compaction."""

import pandas as pd

from tripwire.common.config import AnalystConfig
from tripwire.labels.analyst_sim import ReviewQueue
from tripwire.labels.label_joiner import to_label
from tripwire.stream.sinks import TRAINING_LOCK, compact

T0 = 1_800_000_000_000


def decision(i, score, attack=False):
    return {"txn_id": f"{'a' if attack else 'n'}{i}", "card_id": "c", "amount": 10.0,
            "score": score, "model_version": "m", "event_ts_ms": T0}  # fmt: skip


def test_queue_works_at_capacity_highest_score_first():
    q = ReviewQueue(AnalystConfig(capacity_per_hour=3600, min_review_s=0))
    for i, s in enumerate([0.95, 0.99, 0.97]):
        q.add(decision(i, s), T0)
    out = q.work(T0 + 1000, 2.0, lambda t: False)  # 1 review/s for 2 s
    assert [v["score"] for v in out] == [0.99, 0.97]
    assert len(q.heap) == 1


def test_queue_waits_min_review_time_and_expires_after_sla():
    q = ReviewQueue(AnalystConfig(capacity_per_hour=36000, min_review_s=5, sla_s=60))
    q.add(decision(1, 0.9), T0)
    assert q.work(T0 + 1000, 1.0, lambda t: False) == []
    assert len(q.work(T0 + 6000, 1.0, lambda t: False)) == 1
    q.add(decision(2, 0.9), T0)
    assert q.expire(T0 + 61_000) == 1 and not q.heap


def test_idle_analysts_do_not_bank_capacity():
    q = ReviewQueue(AnalystConfig(capacity_per_hour=3600, min_review_s=0))
    q.work(T0, 3600.0, lambda t: False)  # an idle hour
    for i in range(10):
        q.add(decision(i, 0.9), T0)
    assert len(q.work(T0 + 1, 0.0, lambda t: False)) <= 1


def test_verdict_noise_matches_config():
    cfg = AnalystConfig(capacity_per_hour=3.6e7, min_review_s=0, fraud_detect_rate=0.9,
                        false_alarm_rate=0.05)  # fmt: skip
    q = ReviewQueue(cfg, seed=1)
    for i in range(4000):
        q.add(decision(i, 0.9, attack=i % 2 == 0), T0)
    out = []
    while q.heap:
        out += q.work(T0 + 1, 1.0, lambda t: t.startswith("a"))
    fraud = [v["is_fraud"] for v in out if v["txn_id"].startswith("a")]
    legit = [v["is_fraud"] for v in out if v["txn_id"].startswith("n")]
    assert abs(sum(fraud) / len(fraud) - 0.9) < 0.03
    assert abs(sum(legit) / len(legit) - 0.05) < 0.02


def test_labels_from_both_sources():
    raw = {"txn_id": "t", "event_ts_ms": T0, "chargeback_ts_ms": T0 + 60_000, "source": "dispute"}
    cb = to_label("chargebacks", raw)
    assert cb[:4] == ("t", "chargeback", True, "dispute")
    assert (cb[5] - cb[4]).total_seconds() == 60
    rv = to_label("analyst_reviews", {"txn_id": "t", "event_ts_ms": T0,
                                      "reviewed_ts_ms": T0 + 5000, "is_fraud": False})  # fmt: skip
    assert rv[:3] == ("t", "analyst", False)
    assert to_label("attacks", {}) is None


def test_compaction_merges_old_files_only(tmp_path):
    d = tmp_path / "card_velocity"
    d.mkdir()
    for i in range(3):
        pd.DataFrame({"x": [i, i]}).to_parquet(d / f"live-{100 + i}-abc{i}.parquet")
    merged = compact(tmp_path, min_age_s=0)
    assert merged == {"card_velocity": 3}
    files = list(d.glob("*.parquet"))
    assert len(files) == 1 and files[0].name.startswith("live-c-100-102-")
    assert sorted(pd.read_parquet(files[0])["x"]) == [0, 0, 1, 1, 2, 2]
    pd.DataFrame({"x": [9]}).to_parquet(d / "live-200-new.parquet")
    assert compact(tmp_path, min_age_s=3600) == {}, "fresh files are left alone"
    (tmp_path / TRAINING_LOCK).touch()
    assert compact(tmp_path, min_age_s=0) == {}, "paused while training reads the store"
    assert not list(d.glob(".*")), "no temp files left behind"


def test_compaction_remerges_small_merged_files(tmp_path):
    d = tmp_path / "card_velocity"
    d.mkdir()
    for i in range(2):
        pd.DataFrame({"x": [i]}).to_parquet(d / f"live-{100 + i}-a{i}.parquet")
    compact(tmp_path, min_age_s=0)
    for i in range(2):
        pd.DataFrame({"x": [10 + i]}).to_parquet(d / f"live-{200 + i}-b{i}.parquet")
    assert compact(tmp_path, min_age_s=0) == {"card_velocity": 3}
    files = list(d.glob("*.parquet"))
    assert len(files) == 1 and files[0].name.startswith("live-c-100-201-")
    assert sorted(pd.read_parquet(files[0])["x"]) == [0, 1, 10, 11]
