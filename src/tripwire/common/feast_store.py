"""One way to open the Feast store from any service.

`feast apply` imports repo files as top-level modules (e.g. `on_demand`), and the
on-demand UDF is serialised by reference to that module. Every reader therefore
needs the repo directory on sys.path, which this helper guarantees.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from feast import FeatureStore

from tripwire.common.config import Config


def get_store(cfg: Config) -> FeatureStore:
    repo = str(Path(cfg.feast.repo_path).resolve())
    if repo not in sys.path:
        sys.path.insert(0, repo)
    os.environ.setdefault("FEAST_REDIS", f"{cfg.redis.host}:{cfg.redis.port}")
    return FeatureStore(repo_path=repo)
