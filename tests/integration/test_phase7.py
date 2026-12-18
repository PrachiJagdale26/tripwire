"""Phase 7 acceptance: `make demo` ran the whole storyline on this stack, the leak
experiment is on record, and every Redis primitive has a live signal.

Needs at least one `make demo` run and the executed notebook (results/phase7.md).
"""

import json
import subprocess
from pathlib import Path

import pytest
from helpers import prom_value

pytestmark = pytest.mark.integration
RESULTS = Path("results")


def latest_demo() -> dict:
    runs = sorted(RESULTS.glob("demo-*.json"))
    assert runs, "run make demo"
    return json.loads(runs[-1].read_text())


def test_demo_storyline_completed():
    run = latest_demo()
    assert run["result"] == "completed", run["result"]
    acts = {a["act"]: a for a in run["acts"]}
    assert sorted(acts) == [1, 2, 3, 4, 5, 6]
    assert acts[2]["caught_pct"] > 50  # card testing detected
    assert acts[3]["timeline"][-1]["caught_pct"] < 15  # the attacker evaded
    assert max(acts[4]["psi_top"].values()) > 0.2  # drift fired
    assert acts[5]["verdict"] == "promoted"
    assert acts[6]["caught_before_pct"] < 10 and acts[6]["caught_after_pct"] > 90  # recovery
    assert acts[6]["normal_after"]["blocked_pct"] < 0.1


def test_demo_timings_are_an_override_only():
    # The demo's compressed clocks live in docker-compose.demo.yml; the base stack runs
    # the normal ones, which `make demo` puts back at the end.
    merged = subprocess.run(
        ["docker", "compose", "-f", "docker-compose.yml", "-f", "docker-compose.demo.yml",
         "config", "--format", "json"],
        capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    env = json.loads(merged)["services"]["retrainer"]["environment"]
    assert env["TRIPWIRE__RETRAIN__SHADOW_MIN_S"] == "120"
    live = subprocess.run(
        ["docker", "inspect", "tripwire-retrainer-1", "--format", "{{json .Config.Env}}"],
        capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    assert "TRIPWIRE__RETRAIN__SHADOW_MIN_S" not in live, "demo timings left on: make up"


def test_leak_experiment_on_record():
    nb = json.loads(Path("notebooks/leak_experiment.ipynb").read_text())
    code = [c for c in nb["cells"] if c["cell_type"] == "code"]
    assert all(c.get("execution_count") for c in code), "notebook not executed"
    assert not any(o.get("output_type") == "error" for c in code for o in c.get("outputs", []))
    res = json.loads((RESULTS / "phase7-leak-experiment.json").read_text())["results"]
    ap = {k: v["ap_vs_ground_truth"] for k, v in res.items()}
    for leak in ("leak_hourly", "leak_device_flag"):
        # offline promises more than the same model delivers on point-in-time features
        assert ap[f"{leak}/offline"] > ap[f"{leak}/online"]


def test_bloom_filter_has_a_live_signal():
    # The compromised-device Bloom filter is written by chargebacks and read per txn.
    assert prom_value("sum(tripwire_compromised_device_txns_total)") is not None
