"""Retrainer state machine with drift, training and evaluation stubbed out."""

import json

import pytest

from tripwire.common.config import get_config
from tripwire.retrain import main as rt


@pytest.fixture
def r(tmp_path, monkeypatch):
    cfg = get_config().model_copy(deep=True)
    cfg.training.models_dir = str(tmp_path)
    cfg.retrain.label_wait_s = 100
    cfg.retrain.shadow_min_s = 50
    cfg.retrain.cooldown_s = 30
    (tmp_path / "registry.json").write_text(
        json.dumps({"champion": "m-old", "challenger": None, "history": []})
    )
    clock = {"t": 1000.0}
    monkeypatch.setattr(rt.time, "time", lambda: clock["t"])
    r = rt.Retrainer(cfg)
    r.clock = clock
    r.events = []
    monkeypatch.setattr(r, "event", lambda e, v, d, note: r.events.append((e, v)))
    monkeypatch.setattr(r, "psi_now", lambda: {"is_new_device": 0.4})
    roles = []
    monkeypatch.setattr(
        rt.registry, "set_role", lambda root, role, v, note="": roles.append((role, v))
    )
    r.roles = roles
    return r


def advance(r, s):
    r.clock["t"] += s
    r.step()


def test_drift_waits_for_labels_then_trains_shadows_and_promotes(r, monkeypatch):
    firing = []
    monkeypatch.setattr(r, "drift_firing", lambda: firing)
    monkeypatch.setattr(r, "train", lambda: "m-new")
    advance(r, 10)
    assert r.state == "idle", "no drift, nothing happens"
    firing.append({"alertname": "FeatureDrift"})
    advance(r, 10)
    assert r.state == "waiting_for_labels" and r.events == [("drift", "m-old")]
    advance(r, 50)
    assert r.state == "waiting_for_labels", "label_wait_s not over yet"
    advance(r, 60)
    assert r.state == "shadow" and r.challenger == "m-new"
    good = {"txns": 5000, "labelled_fraud": 80, "champion_net_usd": 100.0,
            "challenger_net_usd": 900.0}  # fmt: skip
    monkeypatch.setattr(rt, "compare", lambda *a: good)
    monkeypatch.setattr(rt.psycopg, "connect", lambda *a, **k: _Null())
    advance(r, 20)
    assert r.state == "shadow", "shadow_min_s not over yet"
    advance(r, 40)
    assert r.state == "cooldown" and r.events[-1] == ("promoted", "m-new")
    assert r.roles == [("champion", "m-new"), ("challenger", None)]
    advance(r, 31)
    assert r.state == "idle"


def test_too_few_labels_keeps_shadowing_then_rejects(r, monkeypatch):
    r._set("shadow")
    r.challenger = "m-new"
    monkeypatch.setattr(rt, "compare", lambda *a: {"txns": 10, "labelled_fraud": 3})
    monkeypatch.setattr(rt.psycopg, "connect", lambda *a, **k: _Null())
    advance(r, 60)
    assert r.state == "shadow", "waits for more final labels"
    advance(r, r.rc.shadow_max_s)
    assert r.state == "cooldown" and r.events[-1] == ("rejected", "m-new")
    assert r.roles == [("challenger", None)], "champion unchanged"


def test_forced_retrain_skips_drift_and_wait(r, monkeypatch):
    monkeypatch.setattr(r, "drift_firing", lambda: [])
    monkeypatch.setattr(r, "train", lambda: None)  # training failed
    r.forced.set()
    advance(r, 1)
    advance(r, 1)
    assert r.state == "cooldown" and not r.forced.is_set()


class _Null:
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_forced_retrain_can_end_the_live_window_early(r, monkeypatch):
    seen = []

    class Done:
        returncode, stderr = 0, ""
        stdout = '{"version": "m-new", "data": {}, "test": {}}'

    monkeypatch.setattr(rt.subprocess, "run", lambda cmd, **k: seen.append(cmd) or Done())
    monkeypatch.setattr(rt.registry, "load_role", lambda *a: None)
    from fastapi.testclient import TestClient

    client = TestClient(rt.create_app(r))
    assert client.post("/retrain", json={"live_until": "2026-12-18T14:00:00Z"}).json()["started"]
    advance(r, 1)
    advance(r, 1)
    assert r.state == "shadow" and r.challenger == "m-new"
    assert seen[0][-2:] == ["--live-until", "2026-12-18T14:00:00Z"]
    assert r.live_until is None  # one retrain only
