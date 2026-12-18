"""`make demo` starts from a backfill-only champion: the one it picks must never have seen
live traffic or use sequence features, and must be on the current dataset schema."""

import importlib.util
import json
from pathlib import Path

from tripwire.training.train import DATASET_SCHEMA

spec = importlib.util.spec_from_file_location("demo", Path("scripts/demo.py"))
demo = importlib.util.module_from_spec(spec)
spec.loader.exec_module(demo)


def model(root: Path, version: str, **data) -> None:
    d = root / version
    d.mkdir(parents=True)
    emb = data.pop("embedding_version", None)
    m = {"version": version, "embedding_version": emb, "data": data}
    (d / "manifest.json").write_text(json.dumps(m))


def test_picks_newest_backfill_only_model(tmp_path):
    model(tmp_path, "m20260101-000000", dataset_schema=DATASET_SCHEMA)
    model(tmp_path, "m20260102-000000", dataset_schema=DATASET_SCHEMA)
    model(tmp_path, "m20260103-000000", dataset_schema=DATASET_SCHEMA, live_window_ms=[1, 2])
    model(tmp_path, "m20260104-000000", dataset_schema=DATASET_SCHEMA, embedding_version="e1")
    model(tmp_path, "m20260105-000000", dataset_schema=DATASET_SCHEMA - 1)
    model(tmp_path, "m20260106-000000")  # before the schema was recorded
    assert demo.find_seed(tmp_path) == "m20260102-000000"


def test_no_seed_means_train_one(tmp_path):
    model(tmp_path, "m20260103-000000", dataset_schema=DATASET_SCHEMA, live_window_ms=[1, 2])
    assert demo.find_seed(tmp_path) is None
