from fastapi.testclient import TestClient

from tripwire.simulator.main import create_app


class FakeCampaign:
    def __init__(self, kind, overrides):
        self.kind, self.overrides = kind, overrides

    def summary(self, now_ms):
        return {"attack_type": self.kind, "params": self.overrides}


class FakeSim:
    def __init__(self):
        self.campaigns, self.tps = {}, 200.0

    def launch(self, kind, overrides, start_level=0, hold=False):
        self.campaigns[kind] = FakeCampaign(kind, overrides)
        return self.campaigns[kind]

    def stop(self, cid):
        return self.campaigns.pop(cid, None) is not None

    def set_tps(self, tps):
        self.tps = tps


def test_control_panel():
    sim = FakeSim()
    api = TestClient(create_app(sim))
    r = api.post("/attacks/card_testing", json={"duration_s": 30})
    assert r.status_code == 200 and r.json()["params"] == {"duration_s": 30}
    assert api.post("/attacks/card_testing").status_code == 200, "body is optional"
    assert api.post("/attacks/nope").status_code == 404
    assert len(api.get("/attacks").json()) == 1
    assert api.delete("/attacks/card_testing").json() == {"stopped": True}
    assert api.post("/traffic", json={"tps": 800}).json() == {"tps": 800}
    assert api.post("/traffic", json={"tps": 99999}).status_code == 422
