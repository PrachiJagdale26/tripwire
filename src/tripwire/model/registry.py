"""File model registry.

models/
  registry.json            {"champion": version, "challenger": version | null, "history": [...]}
  <version>/
    model.txt              LightGBM booster
    manifest.json          features, constraints, params, data windows, label cutoff, thresholds,
                           metrics, git commit: everything needed to reproduce or audit a decision
    importance.json        gain importance + mean |SHAP| on the test split
"""

from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import lightgbm as lgb

from tripwire.embeddings import model as embeddings
from tripwire.model.features import FEAST_FEATURES
from tripwire.model.policy import Thresholds

REQUIRED_FILES = ("model.txt", "manifest.json", "importance.json")


@dataclass
class LoadedModel:
    version: str
    booster: lgb.Booster
    features: list[str]
    thresholds: Thresholds
    manifest: dict[str, Any]
    gru: embeddings.NumpyGRU | None = None  # Phase 6 models: the embedding model they used

    @property
    def feast_features(self) -> list[str]:
        return self.manifest.get("feast_features", FEAST_FEATURES)


def new_version() -> str:
    return time.strftime("m%Y%m%d-%H%M%S", time.gmtime())


def _write_json(path: Path, obj: Any) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=2, default=str) + "\n")
    os.replace(tmp, path)  # atomic: a scorer never reads a half-written file


def save(
    root: Path,
    version: str,
    booster: lgb.Booster,
    manifest: dict[str, Any],
    importance: dict[str, Any],
) -> Path:
    d = root / version
    d.mkdir(parents=True, exist_ok=False)
    booster.save_model(str(d / "model.txt"))
    _write_json(d / "importance.json", importance)
    _write_json(d / "manifest.json", {"version": version, **manifest})
    return d


def pointers(root: Path) -> dict[str, Any]:
    p = root / "registry.json"
    if p.exists():
        return json.loads(p.read_text())
    return {"champion": None, "challenger": None, "history": []}


def set_role(root: Path, role: str, version: str | None, note: str = "") -> dict[str, Any]:
    if role not in ("champion", "challenger"):
        raise ValueError(role)
    if version is not None and not all((root / version / f).exists() for f in REQUIRED_FILES):
        raise FileNotFoundError(f"{version} is incomplete")
    reg = pointers(root)
    reg[role] = version
    reg["history"].append(
        {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), role: version, "note": note}
    )
    root.mkdir(parents=True, exist_ok=True)
    _write_json(root / "registry.json", reg)
    return reg


def load(root: Path, version: str) -> LoadedModel:
    d = root / version
    manifest = json.loads((d / "manifest.json").read_text())
    t = manifest["thresholds"]
    ev = manifest.get("embedding_version")
    gru = embeddings.load(root / "embeddings", ev) if ev else None
    cur = root / "embeddings" / "current"
    if ev and cur.exists() and cur.read_text().strip() != ev:
        # The pusher serves states of the current embedding model only; this model's
        # embedding inputs are another model's state space. Retrain it with --embeddings.
        logging.getLogger(__name__).warning(
            "%s was trained on embedding model %s; the pusher serves %s",
            version, ev, cur.read_text().strip(),
        )  # fmt: skip
    return LoadedModel(
        version=version,
        booster=lgb.Booster(model_file=str(d / "model.txt")),
        features=manifest["features"],
        thresholds=Thresholds(t["review"], t["block"]),
        manifest=manifest,
        gru=gru,
    )


def load_role(root: Path, role: str = "champion") -> LoadedModel | None:
    v = pointers(root).get(role)
    return load(root, v) if v else None
