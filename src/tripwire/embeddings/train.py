"""Train the card sequence GRU (torch), export numpy weights, write offline embeddings.

    uv run --group torch python -m tripwire.embeddings.train      (make embeddings)

1. Sequences: every card's backfill transactions up to the end of the fraud model's
   *train* split (history + the start of the training window), so the GRU never sees
   the val/test hours. Each card's last `max_len` txns; up to `max_cards` cards.
2. Self-supervised: from the state after txn t, predict txn t+1's merchant category
   and amount bucket (cross-entropy, both heads).
3. Export to models/embeddings/<version>/ (numpy weights + meta), point `current` at it.
4. Offline `card_embedding` rows (numpy fold, same weights) for the backfill window and
   for all live transactions so far, stamped with when they would have been visible.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.dataset as ds
import torch
from torch import nn

from tripwire.common.config import Config, get_config
from tripwire.common.feast_store import get_store
from tripwire.common.log import setup_logging
from tripwire.embeddings.model import (
    AMT_DIM,
    HIDDEN,
    INPUT_DIM,
    MCC_DIM,
    N_AMT,
    N_MCC,
    NumpyGRU,
    set_current,
    tokens,
)
from tripwire.embeddings.sequences import embedding_rows, order
from tripwire.model.registry import new_version
from tripwire.stream.sinks import reading_offline_store

log = logging.getLogger("tripwire.embeddings")


class SeqModel(nn.Module):
    def __init__(self) -> None:
        super().__init__()
        self.mcc_emb = nn.Embedding(N_MCC, MCC_DIM)
        self.amt_emb = nn.Embedding(N_AMT, AMT_DIM)
        self.cell = nn.GRUCell(INPUT_DIM, HIDDEN)
        self.head_mcc = nn.Linear(HIDDEN, N_MCC)
        self.head_amt = nn.Linear(HIDDEN, N_AMT)

    def forward(self, mcc: torch.Tensor, amt: torch.Tensor, dense: torch.Tensor,
                mask: torch.Tensor) -> torch.Tensor:  # fmt: skip
        """(B, L) padded sequences; mask True on real txns. Returns the mean loss of
        predicting txn t+1 from the state after txn t."""
        b, steps = mcc.shape
        h = torch.zeros(b, HIDDEN)
        x = torch.cat([self.mcc_emb(mcc), self.amt_emb(amt), dense], dim=2)
        loss, count = torch.zeros(()), torch.zeros(())
        ce = nn.functional.cross_entropy
        for t in range(steps):
            h = torch.where(mask[:, t : t + 1], self.cell(x[:, t], h), h)
            if t + 1 < steps:
                m = mask[:, t + 1]
                if m.any():
                    loss = loss + ce(self.head_mcc(h[m]), mcc[m, t + 1], reduction="sum")
                    loss = loss + ce(self.head_amt(h[m]), amt[m, t + 1], reduction="sum")
                    count = count + m.sum()
        return loss / count.clamp(min=1)

    def to_numpy(self, version: str) -> NumpyGRU:
        sd = {k: v.detach().numpy() for k, v in self.state_dict().items()}
        return NumpyGRU(
            {
                "mcc_emb": sd["mcc_emb.weight"],
                "amt_emb": sd["amt_emb.weight"],
                "w_ih": sd["cell.weight_ih"],
                "w_hh": sd["cell.weight_hh"],
                "b_ih": sd["cell.bias_ih"],
                "b_hh": sd["cell.bias_hh"],
                "head_mcc_w": sd["head_mcc.weight"],
                "head_mcc_b": sd["head_mcc.bias"],
                "head_amt_w": sd["head_amt.weight"],
                "head_amt_b": sd["head_amt.bias"],
            },
            version,
        )


def padded(ev: pd.DataFrame, max_len: int) -> tuple[np.ndarray, ...]:
    """ev from `order`, already cut to each card's last max_len txns."""
    t = tokens(ev["mcc"].to_numpy(), ev["amount"].to_numpy(), ev["event_ts_ms"].to_numpy(),
               ev["prev_ts_ms"].to_numpy())  # fmt: skip
    codes, _ = pd.factorize(ev["card_id"])
    pos = ev.groupby("card_id", sort=False, observed=True).cumcount().to_numpy()
    n = codes.max() + 1
    mcc = np.zeros((n, max_len), np.int64)
    amt = np.zeros((n, max_len), np.int64)
    dense = np.zeros((n, max_len, 3), np.float32)
    mask = np.zeros((n, max_len), bool)
    mcc[codes, pos], amt[codes, pos], dense[codes, pos], mask[codes, pos] = (
        t.mcc,
        t.amt,
        t.dense,
        True,
    )
    return mcc, amt, dense, mask


def read_transactions(cfg: Config, until_ms: int | None = None) -> pd.DataFrame:
    root = Path(cfg.feast.data_dir) / "offline" / "transactions"
    flt = None
    if until_ms is not None:
        flt = ds.field("event_timestamp") < pd.Timestamp(until_ms, unit="ms", tz="UTC")
    t = ds.dataset(str(root), format="parquet").to_table(
        columns=["card_id", "mcc", "amount", "event_timestamp"], filter=flt
    )
    df = t.to_pandas()
    df["event_ts_ms"] = pd.to_datetime(df.pop("event_timestamp"), utc=True).astype("int64") // 10**6
    df["card_id"] = df["card_id"].astype("category")  # ~20M rows: keep strings compact
    return df


def train_split_end(cfg: Config) -> int:
    """End of the fraud model's train split: the first 2/3 of the backfill window."""
    info = json.loads((Path(cfg.feast.data_dir) / "backfill.json").read_text())
    start, end = int(info["window_start_ms"]), int(info["window_end_ms"])
    return start + (end - start) * 2 // 3


def run(cfg: Config, epochs: int, max_len: int, max_cards: int, lag_ms: int) -> str:
    torch.manual_seed(cfg.simulator.seed)
    t0 = time.perf_counter()
    cutoff = train_split_end(cfg)
    off = Path(cfg.feast.data_dir) / "offline"
    with reading_offline_store(off):
        ev = order(read_transactions(cfg, cutoff))
    ev = ev[
        ev.groupby("card_id", sort=False, observed=True)["pos"].transform("max") - ev["pos"]
        < max_len
    ]
    cards = ev["card_id"].unique()
    rng = np.random.default_rng(cfg.simulator.seed)
    keep = rng.choice(cards, min(max_cards, len(cards)), replace=False)
    ev = ev[ev["card_id"].isin(keep)].reset_index(drop=True)
    mcc, amt, dense, mask = (torch.from_numpy(a) for a in padded(ev, max_len))
    log.info(
        "%d sequences, %d txns, built in %.1fs", len(mcc), int(mask.sum()), time.perf_counter() - t0
    )

    n_val = len(mcc) // 10
    model, history = SeqModel(), []
    opt = torch.optim.Adam(model.parameters(), lr=3e-3)
    for epoch in range(epochs):
        model.train()
        perm = torch.randperm(len(mcc) - n_val) + n_val
        for i in range(0, len(perm), 1024):
            b = perm[i : i + 1024]
            opt.zero_grad()
            loss = model(mcc[b], amt[b], dense[b], mask[b])
            loss.backward()
            nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            opt.step()
        model.eval()
        with torch.no_grad():
            val = float(model(mcc[:n_val], amt[:n_val], dense[:n_val], mask[:n_val]))
        history.append(round(val, 4))
        log.info("epoch %d: validation loss %.4f (nats per txn, both heads)", epoch + 1, val)
    # Reference: predicting each card's txns from overall frequencies (no sequence).
    base = _frequency_loss(mcc[:n_val], amt[:n_val], mask[:n_val])
    train_s = time.perf_counter() - t0

    version = "e" + new_version()[1:]
    gru = model.to_numpy(version)
    root = Path(cfg.training.models_dir) / "embeddings"
    meta = {
        "trained_until_ms": cutoff,
        "sequences": len(mcc),
        "txns": int(mask.sum()),
        "max_len": max_len,
        "epochs": epochs,
        "val_loss_per_epoch": history,
        "val_loss_frequency_baseline": round(base, 4),
        "train_seconds": round(train_s, 1),
        "visibility_lag_ms": lag_ms,
    }
    gru.save(root / version, meta)

    t1 = time.perf_counter()
    with reading_offline_store(off):
        info = json.loads((Path(cfg.feast.data_dir) / "backfill.json").read_text())
        all_ev = read_transactions(cfg)
        rows = embedding_rows(gru, all_ev, int(info["window_start_ms"]) - 1, lag_ms)
        out = off / "card_embedding"
        out.mkdir(exist_ok=True)
        for f in out.glob("*.parquet"):  # every older row is another model's state space
            f.unlink()
        rows["event_timestamp"] = pd.to_datetime(rows.pop("event_ts_ms"), unit="ms", utc=True)
        rows.to_parquet(out / f"backfill-{version}.parquet", index=False)
    meta["offline_rows"] = len(rows)
    meta["offline_seconds"] = round(time.perf_counter() - t1, 1)

    # Online: each card's latest state, so the pusher continues from it. The pusher
    # replays Kafka from seeded_until_ms - 120 s and skips txns at or before a card's
    # embedding_as_of_ms: txns not yet flushed to parquet are folded exactly once.
    t2 = time.perf_counter()
    latest = rows.drop_duplicates("card_id", keep="last").copy()
    latest["event_timestamp"] = pd.to_datetime(latest["embedding_as_of_ms"], unit="ms", utc=True)
    store = get_store(cfg)
    for i in range(0, len(latest), 50_000):
        store.write_to_online_store("card_embedding", latest.iloc[i : i + 50_000])
    meta["seeded_cards"] = len(latest)
    meta["seeded_until_ms"] = int(all_ev["event_ts_ms"].max())
    meta["seed_seconds"] = round(time.perf_counter() - t2, 1)
    gru.save(root / version, meta)
    set_current(root, version)
    log.info("embedding model %s: %s", version, json.dumps(meta))
    return version


def _frequency_loss(mcc: torch.Tensor, amt: torch.Tensor, mask: torch.Tensor) -> float:
    pm = torch.bincount(mcc[mask], minlength=N_MCC).float() + 1
    pa = torch.bincount(amt[mask], minlength=N_AMT).float() + 1
    lm, la = (pm / pm.sum()).log(), (pa / pa.sum()).log()
    tgt = mask[:, 1:]
    return float(-(lm[mcc[:, 1:][tgt]].sum() + la[amt[:, 1:][tgt]].sum()) / tgt.sum())


def main() -> None:
    setup_logging()
    ap = argparse.ArgumentParser()
    ap.add_argument("--epochs", type=int, default=4)
    ap.add_argument("--max-len", type=int, default=64)
    ap.add_argument("--max-cards", type=int, default=150_000)
    a = ap.parse_args()
    cfg = get_config()
    run(cfg, a.epochs, a.max_len, a.max_cards, cfg.embeddings.lag_ms)


if __name__ == "__main__":
    main()
