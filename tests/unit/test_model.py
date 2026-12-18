"""Phase 3: feature vector, monotonicity, thresholds, policy, SHAP reasons, registry."""

import json

import numpy as np
import pandas as pd
import pytest

from tripwire.common.config import CostConfig, TrainingConfig
from tripwire.model import registry
from tripwire.model.explain import shap_values, top_reasons
from tripwire.model.features import (
    FEAST_FEATURES,
    MODEL_FEATURES,
    MONOTONE_UP,
    build_vector,
    monotone_constraints,
)
from tripwire.model.policy import ALLOW, BLOCK, REVIEW, Thresholds, decide, net_value
from tripwire.model.thresholds import search
from tripwire.scorer.decision_log import COLUMNS, to_row
from tripwire.training.evaluate import average_precision
from tripwire.training.train import fit, training_weights

T0 = 1_800_000_000_000


def feast_row(**over):
    base = {f.split(":")[1]: 1.0 for f in FEAST_FEATURES}
    base.update(velocity_as_of_ms=T0 - 1000, top_mcc_1=5411, top_mcc_2=5812, top_mcc_3=-1)
    base.update(over)
    return base


def vector(rows, txns):
    feats = {k: [r[k] for r in rows] for k in rows[0]}
    return build_vector(feats, pd.DataFrame(txns))


def txn(**over):
    t = {"amount": 50.0, "mcc": 5411, "channel": "pos", "event_ts_ms": T0}
    t.update(over)
    return t


def test_vector_has_model_columns_in_order():
    x = vector([feast_row()], [txn()])
    assert list(x.columns) == MODEL_FEATURES
    assert x.loc[0, "mcc_in_top3"] == 1 and x.loc[0, "is_online"] == 0


def test_velocity_age_adjustment_zeroes_only_expired_windows():
    # last txn 5 minutes ago: the 1m window is empty now, 10m and 1h still hold it
    x = vector([feast_row(velocity_as_of_ms=T0 - 5 * 60_000, txn_count_1m=3, txn_count_10m=3)],
               [txn()])  # fmt: skip
    assert x.loc[0, "txn_count_1m"] == 0
    assert x.loc[0, "txn_count_10m"] == 3
    assert x.loc[0, "txn_count_1h"] == 1


def test_missing_velocity_means_no_activity():
    row = feast_row(velocity_as_of_ms=None, txn_count_1h=None, distinct_merchants_1h=None)
    x = vector([row], [txn(mcc=4829)])
    assert x.loc[0, "txn_count_1h"] == 0 and x.loc[0, "distinct_merchants_1h"] == 0
    assert x.loc[0, "mcc_in_top3"] == 0


def synthetic(n=4000, seed=0):
    rng = np.random.default_rng(seed)
    x = pd.DataFrame({f: rng.random(n) * 10 for f in MODEL_FEATURES})
    x["mcc"] = rng.choice([5411, 5812, 4829], n)
    # label depends on velocity *and* has a non-monotone pull from amount
    logit = 0.6 * x["txn_count_10m"] + 0.4 * x["cards_per_device_24h"] - 0.5 * x["is_new_device"]
    logit += np.sin(x["amount"]) * 2 - 6
    y = (rng.random(n) < 1 / (1 + np.exp(-logit))).astype(int)
    return x, y.to_numpy()


@pytest.fixture(scope="module")
def small_model():
    x, y = synthetic()
    xv, yv = synthetic(seed=1)
    params = {"num_leaves": 15, "num_boost_round": 60, "early_stopping_rounds": 60}
    return fit(x, y, np.ones(len(y)), xv, yv, np.ones(len(yv)), params)


def test_monotone_constraints_vector():
    c = dict(zip(MODEL_FEATURES, monotone_constraints(), strict=True))
    assert {f for f, v in c.items() if v == 1} == MONOTONE_UP
    assert c["amount"] == 0 and c["amount_zscore"] == 0  # card testing is *small* amounts


@pytest.mark.parametrize("feature", sorted(MONOTONE_UP))
def test_score_never_drops_when_activity_rises(small_model, feature):
    # is_new_device was given a *negative* true effect above: the constraint must win
    x, _ = synthetic(n=200, seed=2)
    grid = np.linspace(0, 12, 25)
    preds = []
    for v in grid:
        xs = x.copy()
        xs[feature] = v
        preds.append(small_model.predict(xs))
    diffs = np.diff(np.array(preds), axis=0)
    assert (diffs >= -1e-12).all(), f"{feature}: score fell as it rose"


def test_shap_contributions_add_up_and_reasons_are_positive(small_model):
    x, _ = synthetic(n=50, seed=3)
    contrib = shap_values(small_model, x)
    raw = small_model.predict(x, raw_score=True)
    assert np.allclose(contrib.sum(axis=1), raw, atol=1e-6)
    reasons = top_reasons(contrib, x)
    assert all(len(r) <= 3 for r in reasons)
    assert all(item["shap"] > 0 for r in reasons for item in r)
    first = reasons[int(np.argmax(raw))]
    assert first and first[0]["feature"] in MODEL_FEATURES


def test_policy_bands():
    t = Thresholds(review=0.3, block=0.8)
    assert list(decide(np.array([0.1, 0.3, 0.79, 0.8, 1.0]), t)) == [
        ALLOW, REVIEW, REVIEW, BLOCK, BLOCK,
    ]  # fmt: skip
    with pytest.raises(ValueError):
        Thresholds(review=0.9, block=0.5)


def test_threshold_search_respects_capacity_and_blocks_obvious_fraud():
    rng = np.random.default_rng(0)
    n = 20_000
    y = (rng.random(n) < 0.02).astype(int)
    scores = np.clip(np.where(y == 1, 0.7, 0.2) + rng.normal(0, 0.15, n), 0, 1)
    amount = rng.uniform(5, 500, n)
    costs = CostConfig()
    for capacity in (10, 100, 1000):
        r = search(scores, y, amount, np.ones(n), 1.0, capacity, costs)
        assert r.reviews_per_hour <= capacity + 1e-9
        assert r.thresholds.review <= r.thresholds.block
        d = decide(scores, r.thresholds)
        assert np.isclose(net_value(d, y, amount, np.ones(n), costs), r.net_value_usd)
        assert r.net_value_usd > 0
    # more analysts can only help
    vals = [
        search(scores, y, amount, np.ones(n), 1.0, c, costs).net_value_usd for c in (0, 50, 500)
    ]
    assert vals == sorted(vals)


def test_training_weights_balance_classes_and_follow_cost():
    meta = pd.DataFrame({"label": [1, 1, 0, 0, 0, 0], "amount": [5.0, 100.0, 1, 1, 1, 1],
                         "sample_weight": [1.0, 1.0, 10, 10, 10, 10]})  # fmt: skip
    w = training_weights(meta, type("C", (), {"costs": CostConfig()})())
    assert np.isclose(w[:2].sum(), w[2:].sum())
    assert np.isclose(w[1] / w[0], 100 / 25)  # $5 fraud is floored at $25


def test_average_precision_perfect_and_weighted():
    y = np.array([1, 0, 1, 0])
    assert average_precision(y, np.array([0.9, 0.1, 0.8, 0.2]), np.ones(4)) == 1.0
    ap = average_precision(y, np.array([0.9, 0.95, 0.1, 0.2]), np.ones(4))
    assert 0 < ap < 1


def test_registry_round_trip(tmp_path, small_model):
    manifest = {"features": MODEL_FEATURES, "thresholds": {"review": 0.4, "block": 0.9}}
    v = registry.new_version()
    registry.save(tmp_path, v, small_model, manifest, {"gain": {}})
    assert {p.name for p in (tmp_path / v).iterdir()} == set(registry.REQUIRED_FILES)
    registry.set_role(tmp_path, "champion", v, "test")
    m = registry.load_role(tmp_path)
    assert m.version == v and m.thresholds == Thresholds(0.4, 0.9)
    assert json.loads((tmp_path / "registry.json").read_text())["history"][-1]["champion"] == v
    with pytest.raises(FileNotFoundError):
        registry.set_role(tmp_path, "challenger", "m-missing")


def test_decision_row_carries_version_thresholds_and_timestamps():
    d = {"txn_id": "t1", "card_id": "c", "device_id": "d", "merchant_id": "m", "amount": 9.5,
         "score": 0.7, "decision": REVIEW, "model_version": "m1",
         "thresholds": {"review": 0.5, "block": 0.9}, "reasons": [], "degraded": False,
         "event_ts_ms": T0}  # fmt: skip
    row = dict(zip(COLUMNS, to_row(d, T0 + 20, T0 + 27), strict=True))
    assert row["model_version"] == "m1" and row["review_threshold"] == 0.5
    assert row["event_ts"].timestamp() * 1000 == T0 and row["latency_ms"] == 7


def test_training_defaults_sample_negatives():
    assert 0 < TrainingConfig().negative_sample_rate <= 1


def test_decision_log_writer_survives_a_bad_database():
    import time as _time

    from tripwire.scorer import decision_log as dl

    before = dl.FAILURES._value.get()
    log = dl.DecisionLog("host=/nonexistent-socket-dir connect_timeout=1", flush_s=0.01)
    log.start()
    log.put(("t1",) + (None,) * (len(COLUMNS) - 1))
    deadline = _time.time() + 5
    while dl.FAILURES._value.get() == before and _time.time() < deadline:
        _time.sleep(0.05)
    assert dl.FAILURES._value.get() > before
    assert log.thread.is_alive(), "a failed write must not kill the writer"
