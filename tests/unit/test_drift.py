"""PSI reference bins and the scorer's sliding drift window."""

import numpy as np
import pytest

from tripwire.monitoring import drift
from tripwire.monitoring.drift import DriftWindow, edges_for, histogram, psi, reference


def test_psi_zero_for_same_distribution_and_grows_with_shift():
    rng = np.random.default_rng(0)
    x = rng.lognormal(3, 1, 100_000)
    ref = reference({"amount": x}, np.ones_like(x))["amount"]
    same = histogram(rng.lognormal(3, 1, 50_000), ref["edges"])
    shifted = histogram(rng.lognormal(3.5, 1, 50_000), ref["edges"])
    assert psi(np.array(ref["props"]), same) < 0.01
    assert psi(np.array(ref["props"]), shifted) > 0.2


def test_tail_edges_see_a_small_fraud_mixture():
    """7 % of traffic moving into the top 1 % must register: deciles alone would hide it."""
    rng = np.random.default_rng(1)
    normal = rng.beta(1, 30, 200_000)
    ref = reference({"score": normal}, np.ones_like(normal))["score"]
    live = np.concatenate([rng.beta(1, 30, 93_000), rng.uniform(0.6, 0.9, 7_000)])
    assert psi(np.array(ref["props"]), histogram(live, ref["edges"])) > 0.2


def test_binary_feature_gets_one_edge_and_weights_count():
    x = np.array([0, 0, 0, 1.0])
    assert edges_for(x, np.ones(4)) == [0.5]
    ref = reference({"is_new_device": x}, np.array([1, 1, 1, 3.0]))["is_new_device"]
    assert ref["props"] == pytest.approx([0.5, 0.5])


def test_window_forgets_old_minutes():
    ref = {"is_online": {"edges": [0.5], "props": [0.5, 0.5]}, "other": {"edges": [], "props": []}}
    w = DriftWindow(ref, window_s=120)
    assert set(w.ref) == {"is_online"}, "only monitored features are tracked"
    w.add({"is_online": np.ones(2000)}, now_s=0)  # all online: big drift
    assert w.psi()["is_online"] > 1
    w.add({"is_online": np.r_[np.zeros(1000), np.ones(1000)]}, now_s=180)
    assert w.psi()["is_online"] == pytest.approx(0, abs=1e-6), "minute 0 dropped"
    assert DriftWindow(ref).psi() == {}, "no PSI before min_count samples"


def test_baseline_becomes_reference_and_flags_shift() -> None:
    rng = np.random.default_rng(1)
    train = {"amount": rng.lognormal(3, 1, 20_000)}
    ref = drift.reference(train, np.ones(20_000))
    base = drift.Baseline(ref, seconds=60, start_s=0)
    base.add({"amount": rng.lognormal(3.2, 1, 5_000)})  # live differs a little from training
    assert not base.done(30)
    assert base.done(61)
    w = drift.DriftWindow(base.reference(), window_s=600)
    w.add({"amount": rng.lognormal(3.2, 1, 5_000)}, 100)
    assert w.psi()["amount"] < 0.02  # same as the baseline: stable
    w2 = drift.DriftWindow(base.reference(), window_s=600)
    w2.add({"amount": rng.lognormal(1.5, 0.5, 5_000)}, 100)
    assert w2.psi()["amount"] > 0.2
