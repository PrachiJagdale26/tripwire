import json
from pathlib import Path

from tripwire.common.config import load_config
from tripwire.common.db import migration_files
from tripwire.common.grafana import annotation_payload
from tripwire.common.topics import desired_topics

ROOT = Path(__file__).resolve().parents[2]
DASHBOARDS = ROOT / "infra/grafana/dashboards"


def test_desired_topics_match_config():
    cfg = load_config(ROOT / "config.yaml", env={})
    topics = {t.topic: t.num_partitions for t in desired_topics(cfg.kafka)}
    assert topics["transactions"] == 6
    assert topics["transactions.dlq"] == 1
    assert set(topics) == set(cfg.kafka.topics)


def test_migrations_are_ordered_and_named(tmp_path: Path):
    for name in ["010_b.sql", "002_a.sql", "notes.txt", "1_bad.sql"]:
        (tmp_path / name).write_text("select 1;")
    assert [p.name for p in migration_files(tmp_path)] == ["002_a.sql", "010_b.sql"]


def test_annotation_payload_tags():
    p = annotation_payload("card testing launched", "attack", ["card_testing"], ts_ms=1)
    assert p == {
        "time": 1,
        "tags": ["tripwire", "attack", "card_testing"],
        "text": "card testing launched",
    }


def test_dashboards_share_annotations():
    names = {"sre", "ml", "business"}
    found = {p.stem for p in DASHBOARDS.glob("*.json")}
    assert names <= found
    expected = None
    for name in names:
        dash = json.loads((DASHBOARDS / f"{name}.json").read_text())
        tags = sorted(
            tuple(a["target"]["tags"]) for a in dash["annotations"]["list"] if "target" in a
        )
        assert ("tripwire", "attack") in tags and ("tripwire", "chaos") in tags
        assert ("tripwire", "deploy") in tags
        expected = expected or tags
        assert tags == expected, f"{name} annotations differ from the others"
