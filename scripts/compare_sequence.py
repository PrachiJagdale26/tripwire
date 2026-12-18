"""Phase 6: the same LightGBM with and without card sequence features, side by side.

    python scripts/compare_sequence.py --base m... --seq m... \
        --window adaptive_L3=2026-12-18T11:47:00Z/12 [--window name=FROM/MINUTES ...]

1. Test split (backfill, labels final): per-attack catch rates from each manifest. Both
   models were trained on the same rows (same window, same negative sample, same seed);
   the only difference is the 17 sequence columns.
2. Held-out live windows: every txn in the window is re-scored by both models (features
   point in time at txn - 1 ms, as in make replay) and checked against simulator ground
   truth. Each model uses its own thresholds, chosen on val for the same review budget.

Writes results/phase6-compare.json and prints the tables.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import psycopg

from tripwire.common.config import get_config
from tripwire.common.log import setup_logging
from tripwire.model import registry
from tripwire.model.features import SEQ_FEATURES
from tripwire.replay.replay import parse_time, read_window, score


def caught_table(tx: pd.DataFrame, hours: float) -> dict[str, Any]:
    flagged = tx["decision"] != "ALLOW"
    out: dict[str, Any] = {}
    for attack, g in tx[tx["attack_type"].notna()].groupby("attack_type"):
        f = g["decision"] != "ALLOW"
        out[attack] = {
            "txns": len(g),
            "caught": round(float(f.mean()), 4),
            "blocked": round(float((g["decision"] == "BLOCK").mean()), 4),
        }
    normal = tx["attack_type"].isna()
    out["normal"] = {
        "txns": int(normal.sum()),
        "flagged": round(float(flagged[normal].mean()), 5),
        "blocked": round(float((tx["decision"][normal] == "BLOCK").mean()), 5),
        "reviews_per_hour": round(float((tx["decision"] == "REVIEW").sum() / hours), 1),
    }
    return out


FPRS = (0.0001, 0.001, 0.01)


def at_equal_fpr(tx: pd.DataFrame, col: str) -> dict[str, float]:
    """Share of attack txns ranked above the score that flags `fpr` of normal txns:
    ranking quality alone, without each model's own thresholds."""
    normal = tx.loc[tx["attack_type"].isna(), col].dropna()
    attack = tx.loc[tx["attack_type"].notna(), col].fillna(-np.inf)
    return {str(f): round(float((attack > normal.quantile(1 - f)).mean()), 4) for f in FPRS}


def surprise_stats(tx: pd.DataFrame) -> dict[str, Any]:
    """Does surprise alone separate each attack from normal txns? AUC by ranks
    (0.5 = no signal); txns with no card state are left out."""
    s = tx[tx["seq_surprise"].notna()]
    normal = s.loc[s["attack_type"].isna(), "seq_surprise"]
    out: dict[str, Any] = {"normal_median": round(float(normal.median()), 3)}
    for attack, g in s[s["attack_type"].notna()].groupby("attack_type"):
        both = pd.concat([g["seq_surprise"], normal]).rank()
        auc = (both.iloc[: len(g)].sum() - len(g) * (len(g) + 1) / 2) / (len(g) * len(normal))
        out[attack] = {"median": round(float(g["seq_surprise"].median()), 3),
                       "auc_vs_normal": round(float(auc), 4)}  # fmt: skip
    return out


def sequence_share(root: Path, version: str) -> dict[str, float]:
    imp = json.loads((root / version / "importance.json").read_text())["mean_abs_shap_test"]
    total = sum(imp.values())
    emb = sum(v for k, v in imp.items() if k.startswith("emb_"))
    return {
        "card_sequence_share": round(emb / total, 4),
        "seq_surprise_share": round(imp.get("seq_surprise", 0.0) / total, 4),
    }


def main() -> None:
    setup_logging()
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    ap.add_argument("--seq", required=True)
    ap.add_argument("--window", action="append", default=[], help="name=ISO_FROM/MINUTES")
    ap.add_argument("--out", default="results/phase6-compare.json")
    a = ap.parse_args()
    cfg = get_config()
    root = Path(cfg.training.models_dir)
    models = {"base": registry.load(root, a.base), "seq": registry.load(root, a.seq)}
    assert models["seq"].gru is not None and models["base"].gru is None
    assert set(models["seq"].features) - set(models["base"].features) == set(SEQ_FEATURES)

    result: dict[str, Any] = {
        "models": {k: m.version for k, m in models.items()},
        "embedding_version": models["seq"].gru.version,
        "thresholds": {k: vars(m.thresholds) for k, m in models.items()},
        "test_split": {
            k: {
                **{
                    f: m.manifest["metrics"]["test"][f]
                    for f in (
                        "ap_vs_ground_truth",
                        "net_value_usd_per_hour",
                        "reviews_per_hour",
                        "normal_blocked_rate",
                        "normal_reviewed_rate",
                    )
                },  # fmt: skip
                "per_attack": m.manifest["metrics"]["test"]["per_attack"],
            }
            for k, m in models.items()
        },
        "seq_importance": sequence_share(root, a.seq),
        "windows": {},
    }
    for spec in a.window:
        name, rest = spec.split("=", 1)
        frm, minutes = rest.rsplit("/", 1)
        start = parse_time(frm)
        end = start + int(float(minutes) * 60_000)
        t0 = time.perf_counter()
        txns = read_window(cfg, f"compare-{name}-{int(time.time())}", start, end)
        with psycopg.connect(cfg.postgres.dsn()) as conn:
            truth = pd.DataFrame(
                conn.execute(
                    "SELECT txn_id, attack_type FROM ground_truth"
                    " WHERE event_ts >= to_timestamp(%s)"
                    " AND event_ts < to_timestamp(%s)",
                    (start / 1000 - 60, end / 1000 + 60),
                ).fetchall(),
                columns=["txn_id", "attack_type"],
            )
        w: dict[str, Any] = {"from": frm, "minutes": float(minutes), "txns_read": len(txns)}
        for k, m in models.items():
            tx = score(cfg, m, txns).merge(truth, on="txn_id", how="left")
            w[k] = caught_table(tx, float(minutes) / 60)
            w[k]["attack_caught_at_normal_flagged"] = at_equal_fpr(tx, "score")
            if "seq_surprise" in tx:
                w["seq_surprise"] = surprise_stats(tx)
                w["seq_surprise"]["attack_caught_at_normal_flagged"] = at_equal_fpr(
                    tx, "seq_surprise"
                )
        w["seconds"] = round(time.perf_counter() - t0, 1)
        result["windows"][name] = w

    Path(a.out).write_text(json.dumps(result, indent=2) + "\n")
    print_tables(result)


def print_tables(r: dict[str, Any]) -> None:
    w = sys.stdout.write
    w(f"\nbase {r['models']['base']}  vs  seq {r['models']['seq']} "
      f"(embedding {r['embedding_version']})\n")  # fmt: skip
    t = r["test_split"]
    w("\nTest split (backfill), share flagged (blocked or reviewed):\n")
    for attack in t["base"]["per_attack"]:
        b = t["base"]["per_attack"][attack]["blocked_or_reviewed"]
        s = t["seq"]["per_attack"][attack]["blocked_or_reviewed"]
        w(f"  {attack:18s} {b:7.2%} -> {s:7.2%}  ({(s - b) * 100:+.2f} pts)\n")
    for f in ("ap_vs_ground_truth", "net_value_usd_per_hour", "normal_blocked_rate"):
        w(f"  {f:24s} {t['base'][f]} -> {t['seq'][f]}\n")
    for name, win in r["windows"].items():
        w(f"\nWindow {name}: {win['from']} + {win['minutes']} min, {win['txns_read']} txns\n")
        for attack in (a for a in win["base"] if a != "attack_caught_at_normal_flagged"):
            b, s = win["base"][attack], win["seq"][attack]
            key = "flagged" if attack == "normal" else "caught"
            w(f"  {attack:18s} n={b['txns']:7d}  {b[key]:8.3%} -> {s[key]:8.3%}\n")
        w("  attack caught at equal share of normal flagged (ranking only):\n")
        for f in map(str, FPRS):
            b = win["base"]["attack_caught_at_normal_flagged"][f]
            s = win["seq"]["attack_caught_at_normal_flagged"][f]
            line = f"    {float(f):.2%} normal flagged: base {b:7.2%}  seq {s:7.2%}"
            if "seq_surprise" in win:
                sur = win["seq_surprise"]["attack_caught_at_normal_flagged"][f]
                line += f"  surprise alone {sur:7.2%}"
            w(line + "\n")
        if "seq_surprise" in win:
            w(f"  seq_surprise alone: {win['seq_surprise']}\n")
    w(f"\nSequence features' share of mean |SHAP| on test: {r['seq_importance']}\n")


if __name__ == "__main__":
    main()
