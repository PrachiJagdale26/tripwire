"""Card sequence model: a GRU over a card's transactions, self-supervised.

Each transaction becomes a small token: merchant category, amount bucket, hour of day,
time since the card's previous transaction. A GRU cell folds tokens into a 16-number
state per card: `h_t = cell(token_t, h_{t-1})`. Two heads read the state and predict
the card's *next* transaction: its category and its amount bucket. No labels are used.

What the fraud model gets (Phase 6, results/phase6.md):

  embedding  h after the card's previous transaction (16 numbers, from Feast)
  surprise   -log p(this txn's category) - log p(this txn's amount bucket), from the
             heads applied to that h: how unusual this txn is *for this card*

Training uses torch (`train.py`, the `torch` dependency group). Serving uses the same
weights in numpy (`NumpyGRU`): one cell step per txn, so the pusher and the scorer
image never load torch. `tests/unit/test_embeddings.py` checks the two agree.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np

from tripwire.simulator.population import MCC_CODES

HIDDEN = 16
N_MCC = len(MCC_CODES)
MCC_DIM, AMT_DIM = 8, 4
# Amount buckets: log-spaced edges from $1 to $5,000 (16 buckets).
AMT_EDGES = np.geomspace(1, 5000, 15)
N_AMT = len(AMT_EDGES) + 1
GAP_CAP_MIN = 60 * 24 * 7  # gaps over a week all look the same
INPUT_DIM = MCC_DIM + AMT_DIM + 3  # + hour sin, hour cos, log gap
_MCC_POS = {int(c): i for i, c in enumerate(MCC_CODES)}


def mcc_index(mcc: np.ndarray) -> np.ndarray:
    return np.array([_MCC_POS.get(int(m), 0) for m in mcc], dtype=np.int64)


def amount_bucket(amount: np.ndarray) -> np.ndarray:
    return np.searchsorted(AMT_EDGES, np.asarray(amount, dtype="float64")).astype(np.int64)


def dense_inputs(ts_ms: np.ndarray, prev_ts_ms: np.ndarray) -> np.ndarray:
    """hour sin, hour cos, log gap (scaled to ~0..1). prev_ts_ms NaN = first txn."""
    ts = np.asarray(ts_ms, dtype="float64")
    hour = (ts / 3_600_000) % 24
    gap_min = (ts - np.asarray(prev_ts_ms, dtype="float64")) / 60_000
    gap_min = np.where(np.isnan(gap_min), GAP_CAP_MIN, np.clip(gap_min, 0, GAP_CAP_MIN))
    log_gap = np.log1p(gap_min) / np.log1p(GAP_CAP_MIN)
    ang = 2 * np.pi * hour / 24
    return np.stack([np.sin(ang), np.cos(ang), log_gap], axis=1).astype("float32")


@dataclass
class Tokens:
    mcc: np.ndarray  # int64 index
    amt: np.ndarray  # int64 bucket
    dense: np.ndarray  # float32 (n, 3)


def tokens(mcc: Any, amount: Any, ts_ms: Any, prev_ts_ms: Any) -> Tokens:
    return Tokens(
        mcc_index(np.asarray(mcc)), amount_bucket(amount), dense_inputs(ts_ms, prev_ts_ms)
    )


def _sigmoid(x: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-x))


def _log_softmax(z: np.ndarray) -> np.ndarray:
    z = z - z.max(axis=1, keepdims=True)
    return z - np.log(np.exp(z).sum(axis=1, keepdims=True))


class NumpyGRU:
    """The trained cell and heads in numpy (torch.nn.GRUCell gate order: r, z, n)."""

    def __init__(self, w: dict[str, np.ndarray], version: str) -> None:
        self.w = {k: np.asarray(v, dtype="float32") for k, v in w.items()}
        self.version = version

    def x(self, t: Tokens) -> np.ndarray:
        return np.concatenate([self.w["mcc_emb"][t.mcc], self.w["amt_emb"][t.amt], t.dense], 1)

    def step(self, t: Tokens, h: np.ndarray) -> np.ndarray:
        """One txn per row: the state after it, given the state before (n, HIDDEN)."""
        w = self.w
        gi = self.x(t) @ w["w_ih"].T + w["b_ih"]
        gh = h @ w["w_hh"].T + w["b_hh"]
        ir, iz, in_ = np.split(gi, 3, axis=1)
        hr, hz, hn = np.split(gh, 3, axis=1)
        r, z = _sigmoid(ir + hr), _sigmoid(iz + hz)
        n = np.tanh(in_ + r * hn)
        return ((1 - z) * n + z * h).astype("float32")

    def surprise(self, h: np.ndarray, mcc_idx: np.ndarray, amt_bucket: np.ndarray) -> np.ndarray:
        """-log p(category) - log p(amount bucket) of a txn, given the state before it."""
        lm = _log_softmax(h @ self.w["head_mcc_w"].T + self.w["head_mcc_b"])
        la = _log_softmax(h @ self.w["head_amt_w"].T + self.w["head_amt_b"])
        rows = np.arange(len(h))
        return -(lm[rows, mcc_idx] + la[rows, amt_bucket])

    def save(self, d: Path, meta: dict[str, Any]) -> None:
        d.mkdir(parents=True, exist_ok=True)
        np.savez(d / "weights.npz", **self.w)
        (d / "meta.json").write_text(json.dumps({"version": self.version, **meta}, indent=2))


def load(root: Path, version: str | None = None) -> NumpyGRU | None:
    """root = models/embeddings. version None = the one `current` points to."""
    if version is None:
        cur = root / "current"
        if not cur.exists():
            return None
        version = cur.read_text().strip()
    d = root / version
    with np.load(d / "weights.npz") as f:
        return NumpyGRU(dict(f), version)


def set_current(root: Path, version: str) -> None:
    tmp = root / "current.tmp"
    tmp.write_text(version + "\n")
    tmp.replace(root / "current")
