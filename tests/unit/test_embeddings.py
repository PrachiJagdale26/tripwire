"""Phase 6 sequence embeddings: the numpy cell, folding, offline stamping, the pusher."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from tripwire.embeddings.model import (
    AMT_DIM,
    HIDDEN,
    INPUT_DIM,
    MCC_DIM,
    N_AMT,
    N_MCC,
    NumpyGRU,
    load,
    set_current,
    tokens,
)
from tripwire.embeddings.pusher import EMB, fold_batch
from tripwire.embeddings.sequences import embedding_rows, fold, order
from tripwire.simulator.population import MCC_CODES


def random_gru(seed: int = 0) -> NumpyGRU:
    r = np.random.default_rng(seed)
    shapes = {
        "mcc_emb": (N_MCC, MCC_DIM), "amt_emb": (N_AMT, AMT_DIM),
        "w_ih": (3 * HIDDEN, INPUT_DIM), "w_hh": (3 * HIDDEN, HIDDEN),
        "b_ih": (3 * HIDDEN,), "b_hh": (3 * HIDDEN,),
        "head_mcc_w": (N_MCC, HIDDEN), "head_mcc_b": (N_MCC,),
        "head_amt_w": (N_AMT, HIDDEN), "head_amt_b": (N_AMT,),
    }  # fmt: skip
    return NumpyGRU({k: r.normal(0, 0.5, s) for k, s in shapes.items()}, "etest")


def events(n_cards: int = 5, seed: int = 1) -> pd.DataFrame:
    r = np.random.default_rng(seed)
    rows = []
    for c in range(n_cards):
        ts = 1_700_000_000_000 + np.sort(r.integers(0, 3_600_000, r.integers(1, 9)))
        for t in ts:
            rows.append({"card_id": f"c{c}", "event_ts_ms": int(t), "mcc": int(r.choice(MCC_CODES)),
                         "amount": float(r.uniform(1, 400))})  # fmt: skip
    return pd.DataFrame(rows).sample(frac=1, random_state=0)  # shuffled: order() must sort


def sequential(gru: NumpyGRU, ev: pd.DataFrame) -> dict[tuple[str, int], np.ndarray]:
    """Reference: one card, one txn at a time."""
    out = {}
    for card, g in ev.sort_values("event_ts_ms").groupby("card_id"):
        h, prev = np.zeros((1, HIDDEN), "float32"), np.nan
        for _, t in g.iterrows():
            h = gru.step(tokens([t.mcc], [t.amount], [t.event_ts_ms], [prev]), h)
            prev = t.event_ts_ms
            out[(card, int(t.event_ts_ms))] = h[0]
    return out


def test_step_matches_gru_equations() -> None:
    gru = random_gru()
    t = tokens([MCC_CODES[0], MCC_CODES[3]], [12.0, 900.0], [0, 3_600_000], [np.nan, 0])
    h = np.random.default_rng(2).normal(size=(2, HIDDEN)).astype("float32")
    w, x = gru.w, gru.x(t)
    sig = lambda v: 1 / (1 + np.exp(-v))  # noqa: E731
    H = HIDDEN
    r = sig(x @ w["w_ih"][:H].T + w["b_ih"][:H] + h @ w["w_hh"][:H].T + w["b_hh"][:H])
    z = sig(
        x @ w["w_ih"][H : 2 * H].T
        + w["b_ih"][H : 2 * H]
        + h @ w["w_hh"][H : 2 * H].T
        + w["b_hh"][H : 2 * H]
    )
    n = np.tanh(
        x @ w["w_ih"][2 * H :].T
        + w["b_ih"][2 * H :]
        + r * (h @ w["w_hh"][2 * H :].T + w["b_hh"][2 * H :])
    )
    np.testing.assert_allclose(gru.step(t, h), (1 - z) * n + z * h, rtol=1e-5, atol=1e-6)


def test_numpy_cell_matches_torch() -> None:
    torch = pytest.importorskip("torch")
    from tripwire.embeddings.train import SeqModel

    torch.manual_seed(0)
    m = SeqModel()
    gru = m.to_numpy("etest")
    t = tokens([MCC_CODES[1]] * 3, [5.0, 50.0, 500.0], [0, 60_000, 7_200_000], [np.nan, 0, 60_000])
    h = np.random.default_rng(3).normal(size=(3, HIDDEN)).astype("float32")
    x = torch.from_numpy(gru.x(t))
    want = m.cell(x, torch.from_numpy(h)).detach().numpy()
    np.testing.assert_allclose(gru.step(t, h), want, rtol=1e-4, atol=1e-5)


def test_surprise_is_a_log_probability() -> None:
    gru = random_gru()
    h = np.random.default_rng(4).normal(size=(1, HIDDEN)).astype("float32")
    mcc = np.repeat(np.arange(N_MCC), N_AMT)
    amt = np.tile(np.arange(N_AMT), N_MCC)
    s = gru.surprise(np.repeat(h, len(mcc), 0), mcc, amt)
    assert (s > 0).all()
    assert np.exp(-s).sum() == pytest.approx(1.0, abs=1e-4)  # p(mcc) p(amt) sums to 1


def test_fold_matches_one_txn_at_a_time() -> None:
    gru, ev = random_gru(), events()
    o = order(ev)
    got = fold(gru, o, np.ones(len(o), bool))
    ref = sequential(gru, ev)
    for i, row in enumerate(o.itertuples()):
        np.testing.assert_allclose(
            got[i], ref[(row.card_id, row.event_ts_ms)], rtol=1e-5, atol=1e-6
        )


def test_embedding_rows_stamped_when_visible() -> None:
    gru, ev = random_gru(), events(n_cards=20)
    start = int(ev["event_ts_ms"].median())
    rows = embedding_rows(gru, ev, start, lag_ms=1000)
    ref = sequential(gru, ev)
    # Every txn in the window, plus each card's last txn before it (if it has one).
    before = ev[ev["event_ts_ms"] < start].groupby("card_id")["event_ts_ms"].max()
    assert len(rows) == (ev["event_ts_ms"] >= start).sum() + len(before)
    assert (rows["event_ts_ms"] == rows["embedding_as_of_ms"] + 1000).all()
    for r in rows.itertuples():
        np.testing.assert_allclose(
            [getattr(r, c) for c in EMB],
            ref[(r.card_id, r.embedding_as_of_ms)],
            rtol=1e-5,
            atol=1e-6,
        )


class FakeStates:
    def __init__(self) -> None:
        self.h: dict[str, np.ndarray] = {}
        self.last_ts: dict[str, float] = {}

    def prefetch(self, cards: list[str]) -> None:
        for c in cards:
            self.h.setdefault(c, np.zeros(HIDDEN, "float32"))
            self.last_ts.setdefault(c, float("nan"))


def as_txns(ev: pd.DataFrame) -> list[dict]:
    return ev.sort_values("event_ts_ms").to_dict("records")  # Kafka: per-card time order


def test_pusher_batches_equal_one_fold() -> None:
    gru, ev = random_gru(), events(n_cards=8)
    txns = as_txns(ev)
    states = FakeStates()
    latest = {}
    for i in range(0, len(txns), 7):  # arbitrary micro-batches, cards split across them
        b = txns[i : i + 7]
        states.prefetch([t["card_id"] for t in b])
        latest.update({r["card_id"]: r for r in fold_batch(gru, states, b)})
    ref = sequential(gru, ev)
    for c, r in latest.items():
        np.testing.assert_allclose(
            [r[k] for k in EMB], ref[(c, r["embedding_as_of_ms"])], rtol=1e-5, atol=1e-6
        )
    assert {c: r["embedding_as_of_ms"] for c, r in latest.items()} == ev.groupby("card_id")[
        "event_ts_ms"
    ].max().to_dict()


def test_pusher_skips_txns_already_in_the_state() -> None:
    """After a seed (or a Kafka replay), txns at or before the state's time fold once."""
    gru, ev = random_gru(), events(n_cards=6)
    txns = as_txns(ev)
    states = FakeStates()
    states.prefetch([t["card_id"] for t in txns])
    fold_batch(gru, states, txns)
    once = {c: h.copy() for c, h in states.h.items()}
    assert fold_batch(gru, states, txns) == []  # the whole batch replayed: no change
    for c in once:
        np.testing.assert_array_equal(states.h[c], once[c])


def test_load_follows_current(tmp_path) -> None:  # noqa: ANN001
    root = tmp_path / "embeddings"
    assert load(root) is None
    random_gru(1).save(root / "e1", {})
    g2 = random_gru(2)
    g2.version = "e2"
    g2.save(root / "e2", {})
    set_current(root, "e2")
    got = load(root)
    assert got is not None and got.version == "e2"
    np.testing.assert_array_equal(got.w["w_ih"], g2.w["w_ih"])


def test_sequence_features_mask_states_at_or_after_the_txn() -> None:
    from tripwire.model.features import EMB as FEMB
    from tripwire.model.features import FEAST_FEATURES, build_vector, model_features

    gru = random_gru()
    ts = 1_700_000_000_000
    h = np.random.default_rng(5).normal(size=HIDDEN).tolist()
    feats = {f.split(":")[1]: [1.0] * 3 for f in FEAST_FEATURES}
    for i, c in enumerate(FEMB):
        feats[c] = [h[i], h[i], None]  # third card: no state in Feast
    feats["embedding_as_of_ms"] = [ts - 5000, ts, None]  # second: pusher got ahead
    txns = pd.DataFrame(
        {"amount": [20.0] * 3, "mcc": [MCC_CODES[0]] * 3, "channel": ["pos"] * 3,
         "event_ts_ms": [ts] * 3}
    )  # fmt: skip
    x = build_vector(feats, txns, gru)
    assert list(x.columns) == model_features(gru)
    assert x.loc[0, FEMB].notna().all() and np.isfinite(x.loc[0, "seq_surprise"])
    want = gru.surprise(np.array([h], "float32"), np.array([0]), np.array([np.searchsorted(
        np.geomspace(1, 5000, 15), 20.0)]))[0]  # fmt: skip
    assert x.loc[0, "seq_surprise"] == pytest.approx(want, rel=1e-5)
    assert x.loc[1:, [*FEMB, "seq_surprise"]].isna().all().all()


def test_reasons_group_the_embedding() -> None:
    from tripwire.model.explain import top_reasons

    x = pd.DataFrame([[1.0, 2.0, *([0.5] * HIDDEN)]], columns=["amount", "seq_surprise", *EMB])
    contrib = np.array([[0.1, 0.2, *([0.05] * HIDDEN), -1.0]])  # embedding total 0.8
    (r,) = top_reasons(contrib, x)
    assert [d["feature"] for d in r] == ["card_sequence", "seq_surprise", "amount"]
    assert r[0]["shap"] == pytest.approx(0.8) and r[0]["value"] is None
