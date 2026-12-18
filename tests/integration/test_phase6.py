"""Phase 6 acceptance: card sequence embeddings run off the scoring path and stay fresh;
the comparison with and without them is on record, including where they did not help.

Needs `make up` after `make embeddings` (results/phase6.md).
"""

import json
import time
from pathlib import Path

import httpx
import numpy as np
import psycopg
import pytest
from helpers import prom_value

from tripwire.common.config import get_config
from tripwire.common.feast_store import get_store
from tripwire.embeddings.model import HIDDEN, load
from tripwire.model import registry
from tripwire.model.features import EMBEDDING_FEAST, SEQ_FEATURES

pytestmark = pytest.mark.integration
SIM = "http://localhost:8001"


@pytest.fixture(scope="module")
def cfg():
    get_config.cache_clear()
    return get_config()


def test_embedding_model_is_current(cfg):
    gru = load(Path(cfg.training.models_dir) / "embeddings")
    assert gru is not None, "run make embeddings"
    meta = json.loads((Path(cfg.training.models_dir) / "embeddings" / gru.version / "meta.json")
                      .read_text())  # fmt: skip
    # The GRU predicts a card's next txn better than overall frequencies do.
    assert meta["val_loss_per_epoch"][-1] < meta["val_loss_frequency_baseline"]


def test_pusher_keeps_up_with_live_traffic():
    folded = prom_value("sum(rate(tripwire_embedding_txns_total[1m]))")
    traffic = prom_value("sum(rate(tripwire_sim_events_total[1m]))")
    assert folded and traffic and folded > 0.9 * traffic, (folded, traffic)
    lag = prom_value('sum(tripwire_consumer_lag_messages{job="embedding-pusher"})')
    assert lag is not None and lag < 2000
    vis = "sum by (le) (rate(tripwire_embedding_visible_seconds_bucket[5m]))"
    p99 = prom_value(f"histogram_quantile(0.99, {vis})")
    assert p99 is not None and p99 < 5, f"card state visible {p99:.2f}s after its txn (p99)"


def test_online_states_are_fresh_for_active_cards(cfg):
    with psycopg.connect(cfg.postgres.dsn()) as conn:  # cards the scorer just decided
        cards = [r[0] for r in conn.execute(
            "SELECT card_id FROM decisions WHERE decided_ts > now() - interval '30 seconds'"
            " LIMIT 200").fetchall()]  # fmt: skip
    assert cards
    got = (
        get_store(cfg)
        .get_online_features(features=EMBEDDING_FEAST, entity_rows=[{"card_id": x} for x in cards])
        .to_dict()
    )
    asof = np.array([v for v in got["embedding_as_of_ms"] if v is not None], dtype="float64")
    assert len(asof) == len(cards), "every active card has a state online"
    age_s = time.time() - asof / 1000
    assert np.median(age_s) < 120, f"median state age {np.median(age_s):.0f}s"
    h = np.array([[got[f"emb_{i}"][j] for i in range(HIDDEN)] for j in range(len(cards))])
    assert np.isfinite(h).all() and (np.abs(h) <= 1).all()  # GRU states live in [-1, 1]


def test_sequence_model_registered_with_its_embedding(cfg):
    root = Path(cfg.training.models_dir)

    def uses_embedding(v: str) -> bool:
        return bool(json.loads((root / v / "manifest.json").read_text()).get("embedding_version"))

    seq = [v for v in sorted(p.name for p in root.glob("m*")) if uses_embedding(v)]
    assert seq, "train one with make train EMBEDDINGS=1"
    m = registry.load(root, seq[-1])
    assert m.gru is not None and set(SEQ_FEATURES) <= set(m.features)
    assert set(EMBEDDING_FEAST) <= set(m.feast_features)


def test_comparison_on_record_including_where_it_did_not_help():
    r = json.loads(Path("results/phase6-compare-final.json").read_text())
    assert set(r["test_split"]) == {"base", "seq"}
    assert {"live_L3_fresh", "live_L4_fresh"} <= set(r["windows"])
    for w in r["windows"].values():
        assert w["base"]["adaptive"]["txns"] == w["seq"]["adaptive"]["txns"] > 1000
    doc = Path("results/phase6.md").read_text()
    assert "did not help" in doc.lower()


def test_adaptive_attacker_can_be_held_at_a_level():
    with httpx.Client(base_url=SIM, timeout=10) as c:
        camp = c.post("/attacks/adaptive",
                      json={"start_level": 4, "hold": True, "duration_s": 3}).json()  # fmt: skip
        # victim_cards: 80, or 2,000 once a level >= 3 attacker has sent its first txns
        assert (camp["adaptive"]["level"], camp["adaptive"]["name"]) == (4, "spoofed_device")
        assert c.post("/attacks/card_testing", json={"start_level": 2}).status_code == 422
    assert prom_value("max(tripwire_sim_adaptive_level)") is not None
