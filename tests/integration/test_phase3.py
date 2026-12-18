"""Phase 3 acceptance: registry, champion monotonicity, scorer decisions + decision log.

Needs `make up` and `make train`. Ground truth (`attacks` topic) is read only to report
how each attack was decided.
"""

import json
import time
from pathlib import Path

import httpx
import numpy as np
import pandas as pd
import psycopg
import pytest
from helpers import drain, prom_value, tail_consumer

from tripwire.common.config import get_config
from tripwire.model import registry
from tripwire.model.features import MODEL_FEATURES, MONOTONE_UP

pytestmark = pytest.mark.integration
SIM, SCORER = "http://localhost:8001", "http://localhost:8002"
MODELS = Path("models")
MANIFEST_KEYS = {
    "version", "created_at", "git_commit", "features", "feast_features", "monotone_constraints",
    "params", "best_iteration", "data", "weights", "thresholds", "metrics", "timings_s",
}  # fmt: skip


@pytest.fixture(scope="module")
def cfg():
    get_config.cache_clear()
    return get_config()


@pytest.fixture(scope="module")
def champion():
    m = registry.load_role(MODELS)
    assert m is not None, "no champion: run `make train`"
    return m


def test_registry_folder_complete(champion):
    d = MODELS / champion.version
    for f in registry.REQUIRED_FILES:
        assert (d / f).stat().st_size > 0, f
    man = json.loads((d / "manifest.json").read_text())
    assert set(man) >= MANIFEST_KEYS
    assert man["features"] == MODEL_FEATURES
    data = man["data"]
    assert data["split_rows"]["train"] > 0 and data["split_positives"]["test"] > 0
    # A retrain (Phase 5) adds the last hour of live traffic to train only, so its train
    # split ends after test; the backfill part still ends before val.
    if "live" not in data:
        assert data["splits_ms"]["train"][1] < data["splits_ms"]["val"][0]
    else:
        assert data["live_window_ms"][0] > data["splits_ms"]["test"][1]
    assert data["splits_ms"]["val"][1] < data["splits_ms"]["test"][0], "time splits, no overlap"
    t = man["thresholds"]
    assert 0 <= t["review"] <= t["block"] <= 1
    assert t["val_reviews_per_hour"] <= t["review_capacity_per_hour"]
    per_attack = man["metrics"]["test"]["per_attack"]
    assert set(per_attack) == {"card_testing", "account_takeover", "mule_ring", "adaptive"}


def test_champion_is_monotone_in_activity(champion):
    """Sweep each constrained feature on real-looking rows: the score never falls."""
    rng = np.random.default_rng(0)
    x = pd.DataFrame({f: rng.gamma(1.5, 2.0, 300) for f in MODEL_FEATURES})
    x["mcc"] = rng.choice([5411, 5812, 5999, 4829, 5732], 300)
    x["is_online"] = rng.integers(0, 2, 300)
    x["mcc_in_top3"] = rng.integers(0, 2, 300)
    x["is_new_device"] = rng.integers(0, 2, 300)
    for f in sorted(MONOTONE_UP):
        hi = 1 if f == "is_new_device" else 60
        preds = []
        for v in np.linspace(0, hi, 13):
            xs = x.copy()
            xs[f] = v
            preds.append(champion.booster.predict(xs[champion.features]))
        assert (np.diff(np.array(preds), axis=0) >= -1e-12).all(), f


def test_scorer_serves_the_champion(champion):
    h = httpx.get(f"{SCORER}/health", timeout=5).json()
    assert h == {"ok": True, "model_version": champion.version}
    info = httpx.get(f"{SCORER}/model", timeout=5).json()
    assert info["thresholds"]["block"] == champion.thresholds.block


def test_score_endpoint_explains(cfg):
    txn = {
        "txn_id": "t-api-1", "event_ts_ms": int(time.time() * 1000), "card_id": "c0000001",
        "account_id": "a0000001", "device_id": "d-unknown", "ip": "10.0.0.1",
        "merchant_id": "m000001", "mcc": 4829, "amount": 900.0, "lat": 0.0, "lon": 0.0,
        "channel": "online",
    }  # fmt: skip
    r = httpx.post(f"{SCORER}/score", json=txn, timeout=10)
    assert r.status_code == 200, r.text
    d = r.json()
    assert d["decision"] in {"ALLOW", "REVIEW", "BLOCK"} and 0 <= d["score"] <= 1
    assert set(d["stage_ms"]) == {"fetch", "vector", "predict", "explain", "policy"}
    assert len(d["reasons"]) <= 3
    bad = httpx.post(f"{SCORER}/score", json={**txn, "amount": -1}, timeout=5)
    assert bad.status_code == 422


@pytest.fixture(scope="module")
def attack_decisions(cfg):
    """Run card testing + ATO + mule ring for 45 s; collect decisions and ground truth."""
    dec, gt = tail_consumer(cfg, "decisions"), tail_consumer(cfg, "attacks")
    started = time.time()
    for kind, body in [
        ("card_testing", {"duration_s": 45}),
        ("account_takeover", {"duration_s": 45, "rate_per_s": 3}),
        ("mule_ring", {"duration_s": 45}),
    ]:
        assert httpx.post(f"{SIM}/attacks/{kind}", json=body, timeout=5).status_code == 200
    decisions = [json.loads(m.value()) for m in drain(dec, 55)]
    truth = {
        json.loads(m.value())["txn_id"]: json.loads(m.value())["attack_type"] for m in drain(gt, 2)
    }
    return {"decisions": decisions, "truth": truth, "started": started}


def test_decisions_carry_version_thresholds_reasons(attack_decisions, champion):
    ds = attack_decisions["decisions"]
    assert len(ds) > 5000
    for d in ds[:2000]:
        assert d["model_version"] == champion.version
        assert d["thresholds"] == {
            "review": champion.thresholds.review,
            "block": champion.thresholds.block,
        }
        assert d["decision"] in {"ALLOW", "REVIEW", "BLOCK"} and d["degraded"] is False
        assert isinstance(d["reasons"], list)
        if d["decision"] != "ALLOW":
            assert 1 <= len(d["reasons"]) <= 3, "flagged decisions are explained"


def test_attacks_are_stopped_normal_traffic_flows(attack_decisions):
    truth = attack_decisions["truth"]
    df = pd.DataFrame(attack_decisions["decisions"])
    df["attack_type"] = df["txn_id"].map(truth).fillna("normal")
    share = (
        df.assign(stopped=df["decision"] != "ALLOW", blocked=df["decision"] == "BLOCK")
        .groupby("attack_type")[["stopped", "blocked"]]
        .mean()
    )
    counts = df["attack_type"].value_counts()
    for kind, row in share.iterrows():
        print(
            f"LIVE {kind}: txns={counts[kind]} blocked={row['blocked']:.4f} "
            f"blocked_or_review={row['stopped']:.4f}"
        )
    assert share.loc["normal", "blocked"] < 0.002
    for kind in ("card_testing", "account_takeover", "mule_ring"):
        assert share.loc[kind, "stopped"] > 0.5, kind


def test_decision_log_rows(cfg, attack_decisions):
    time.sleep(3)  # writer flushes every second
    ids = [d["txn_id"] for d in attack_decisions["decisions"][:3000]]
    with psycopg.connect(cfg.postgres.dsn()) as conn:
        rows = conn.execute(
            "SELECT model_version, review_threshold, block_threshold, event_ts, consumed_ts,"
            " decided_ts, latency_ms, reasons FROM decisions WHERE txn_id = ANY(%s)",
            (ids,),
        ).fetchall()
    assert len(rows) == len(ids), "every produced decision is logged"
    for version, rt, bt, ev, cons, dec, lat, reasons in rows:
        assert version and rt is not None and bt is not None
        assert ev <= cons <= dec
        assert lat >= 0 and isinstance(reasons, list)


def test_scoring_p99_within_budget():
    p99 = prom_value(
        "histogram_quantile(0.99, sum by (le)"
        ' (rate(tripwire_scorer_latency_seconds_bucket{job="scorer"}[2m])))'
    )
    print(f"LATENCY scorer p99 (2m, during attacks) = {p99 * 1000:.1f} ms")
    assert p99 is not None and p99 < 0.05


def test_deploy_annotation_for_champion(cfg, champion):
    found = httpx.get(
        f"{cfg.grafana.url}/api/annotations",
        auth=cfg.grafana.auth,
        params={"tags": ["tripwire", "deploy"], "limit": 50},
        timeout=5,
    ).json()
    assert any(champion.version in a["tags"] for a in found)
