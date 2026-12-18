"""Run the GRU over every card's transactions in time order (numpy, no torch).

`fold` walks position k of every card at once (all cards' 1st txn, then all 2nd, ...),
so the Python loop runs max-txns-per-card times, not once per txn.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from tripwire.embeddings.model import HIDDEN, NumpyGRU, tokens


def order(events: pd.DataFrame) -> pd.DataFrame:
    """Sorted by card then time, with `pos` (0-based position within the card) and
    `prev_ts_ms` (the card's previous txn time, NaN for its first)."""
    ev = events.sort_values(["card_id", "event_ts_ms"], kind="stable", ignore_index=True)
    ev["pos"] = ev.groupby("card_id", sort=False, observed=True).cumcount()
    prev = ev.groupby("card_id", sort=False, observed=True)["event_ts_ms"].shift(1)
    ev["prev_ts_ms"] = prev.astype("float64")
    return ev


def fold(gru: NumpyGRU, ev: pd.DataFrame, emit: np.ndarray) -> np.ndarray:
    """ev from `order`. Returns the state *after* each txn for rows where emit is True,
    in ev order (shape: emit.sum() x HIDDEN)."""
    card_codes, _ = pd.factorize(ev["card_id"])
    state = np.zeros((card_codes.max() + 1, HIDDEN), dtype="float32")
    out = np.zeros((len(ev), HIDDEN), dtype="float32") if emit.any() else None
    pos = ev["pos"].to_numpy()
    t = tokens(ev["mcc"].to_numpy(), ev["amount"].to_numpy(), ev["event_ts_ms"].to_numpy(),
               ev["prev_ts_ms"].to_numpy())  # fmt: skip
    for k in range(int(pos.max()) + 1):
        rows = np.flatnonzero(pos == k)
        cards = card_codes[rows]
        sub = type(t)(t.mcc[rows], t.amt[rows], t.dense[rows])
        state[cards] = gru.step(sub, state[cards])
        if out is not None:
            out[rows] = state[cards]
    return out[emit] if out is not None else np.zeros((0, HIDDEN), "float32")


def embedding_rows(
    gru: NumpyGRU, events: pd.DataFrame, emit_from_ms: int, lag_ms: int
) -> pd.DataFrame:
    """Offline `card_embedding` rows for txns at or after emit_from_ms, plus each card's
    last state before it (so the first txns in the window have a history).

    event_ts_ms = txn time + lag_ms: when the pusher would have made it visible online.
    Stamping with the txn time instead would let training see states the scorer could
    not have had yet (card testing fires several txns a second; the pusher flushes
    every second).
    """
    ev = order(events)
    ts = ev["event_ts_ms"].to_numpy()
    in_window = ts >= emit_from_ms
    last_before = (
        ~in_window
        & (
            ev["card_id"].ne(ev["card_id"].shift(-1))
            | (ev["event_ts_ms"].shift(-1) >= emit_from_ms)
        ).to_numpy()
    )
    emit = in_window | last_before
    h = fold(gru, ev, emit)
    sel = ev[emit]
    df = pd.DataFrame(h, columns=[f"emb_{i}" for i in range(HIDDEN)])
    df.insert(0, "card_id", sel["card_id"].to_numpy())
    df["embedding_as_of_ms"] = sel["event_ts_ms"].to_numpy()
    df["event_ts_ms"] = sel["event_ts_ms"].to_numpy() + lag_ms
    return df
