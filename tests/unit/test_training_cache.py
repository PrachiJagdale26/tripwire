"""The backfill dataset is cached once its labels are final, and round-trips exactly."""

import numpy as np
import pandas as pd

from tripwire.common.config import get_config
from tripwire.model.features import MODEL_FEATURES
from tripwire.training import train
from tripwire.training.dataset import Dataset


def test_cached_build_round_trips_and_skips_pending(tmp_path, monkeypatch):
    cfg = get_config().model_copy(deep=True)
    cfg.feast.data_dir = str(tmp_path)
    x = pd.DataFrame({f: np.arange(3.0) for f in MODEL_FEATURES})
    x["mcc"] = [5411, 5999, 4829]
    meta = pd.DataFrame(
        {
            "txn_id": ["a", "b", "c"],
            "card_id": ["c"] * 3,
            "event_ts_ms": [1, 2, 3],
            "amount": [1.0, 2, 3],
            "label": [0, 1, 0],
            "sample_weight": [10, 1, 10.0],
            "label_ts_ms": [None, 5, None],
        }
    )
    calls = []

    def fake_build(*a, **k):
        calls.append(1)
        pending = 1 if len(calls) == 1 else 0
        return Dataset(x, meta, (0, 9), 9, {"labels_pending_at_cutoff": pending})

    monkeypatch.setattr(train, "build", fake_build)
    train.cached_build(cfg, 0, 9, 9)
    assert not list(tmp_path.glob("cache/*.parquet")), "labels still pending: not cached"
    train.cached_build(cfg, 0, 9, 9)
    again = train.cached_build(cfg, 0, 9, 9)
    assert len(calls) == 2 and again.stats["cached"]
    assert again.x.equals(x) and again.meta.equals(meta)


def test_load_labels_reads_backfill_and_live_chargeback_files(tmp_path):
    import pandas as pd

    from tripwire.training.dataset import load_labels

    (tmp_path / "labels").mkdir()
    (tmp_path / "offline" / "chargebacks").mkdir(parents=True)
    pd.DataFrame({"txn_id": ["a"], "event_ts_ms": [100]}).to_parquet(
        tmp_path / "labels" / "chargebacks-backfill.parquet"
    )
    pd.DataFrame({"txn_id": ["b", "c"], "chargeback_ts_ms": [200, 900]}).to_parquet(
        tmp_path / "offline" / "chargebacks" / "live-1.parquet"
    )
    arrived, pending = load_labels(tmp_path, cutoff_ms=500)
    assert sorted(arrived["txn_id"]) == ["a", "b"]
    assert list(pending["txn_id"]) == ["c"]
