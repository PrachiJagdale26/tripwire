import json
from pathlib import Path

import numpy as np
import pytest

from tripwire.common.config import AttackParams, load_config
from tripwire.common.schemas import MalformedEvent, parse_transaction
from tripwire.simulator.attacks import AdaptivePolicy, Campaign
from tripwire.simulator.engine import chargeback_delay_ms
from tripwire.simulator.population import CITIES, Population, txn_ids

ROOT = Path(__file__).resolve().parents[2]
CFG = load_config(ROOT / "config.yaml", env={})


@pytest.fixture(scope="module")
def pop():
    return Population.build(7, 5000, 800)


def sample(pop, seed):
    rng = np.random.default_rng(seed)
    cards = rng.integers(0, pop.n_cards, 200)
    ev = pop.normal_events(rng, cards, np.arange(200, dtype=np.int64) * 1000)
    return pop.to_records(ev, txn_ids(rng, 200))


def test_same_seed_same_events(pop):
    again = Population.build(7, 5000, 800)
    assert np.array_equal(pop.amt_mu, again.amt_mu)
    assert sample(pop, 3) == sample(again, 3)
    assert sample(pop, 3) != sample(pop, 4)


def test_normal_events_are_valid_transactions(pop):
    for rec in sample(pop, 1):
        assert parse_transaction(json.dumps(rec).encode())["card_id"] == rec["card_id"]


def test_profiles_are_stable_behaviour(pop):
    rng = np.random.default_rng(0)
    card = np.full(2000, 42)
    ev = pop.normal_events(rng, card, np.zeros(2000, dtype=np.int64))
    usual = set(pop.pref_mcc[42])
    share = np.isin(ev["mcc_idx"], list(usual)).mean()
    assert share > 0.85, "cards mostly shop in their preferred MCCs"
    assert np.abs(ev["lat"] - pop.home[42, 0]).max() < 0.2, "normal txns stay near home"


@pytest.mark.parametrize(
    "raw,reason",
    [
        (b"not json", "not JSON"),
        (b"[1,2]", "not a JSON object"),
        (json.dumps({"txn_id": "t"}).encode(), "missing"),
        (None, "empty"),
    ],
)
def test_malformed_rejected(raw, reason):
    with pytest.raises(MalformedEvent, match=reason):
        parse_transaction(raw)


def test_bad_types_rejected(pop):
    rec = sample(pop, 1)[0]
    for field, bad in [("amount", "12"), ("mcc", True), ("amount", -5.0)]:
        with pytest.raises(MalformedEvent):
            parse_transaction(json.dumps({**rec, field: bad}).encode())


def make(pop, kind, **kw):
    params = CFG.attacks[kind].model_copy(update=kw)
    return Campaign(kind, params, 0, pop, np.random.default_rng(1))


def run_campaign(camp, seconds=20):
    out = []
    for t in range(1000, seconds * 1000 + 1, 1000):
        out += camp.generate(t, 1.0)
    return out


def test_card_testing_shape(pop):
    recs = run_campaign(make(pop, "card_testing"))
    assert len(recs) > 300
    assert max(r["amount"] for r in recs) <= 3.0
    assert len({r["merchant_id"] for r in recs}) > 100, "spread across many merchants"
    assert len({r["device_id"] for r in recs}) <= 3


def test_account_takeover_shape(pop):
    camp = make(pop, "account_takeover", rate_per_s=20)
    recs = run_campaign(camp)
    for r in recs:
        idx = int(r["card_id"][1:])
        assert r["device_id"].startswith("dato-"), "new device"
        assert r["amount"] > np.exp(pop.amt_mu[idx]) * 5, "well above the card's usual spend"
        home_city = CITIES[pop.city[idx]]
        assert np.hypot(r["lat"] - home_city[0], r["lon"] - home_city[1]) > 1, "new geo"


def test_mule_ring_shares_devices(pop):
    recs = run_campaign(make(pop, "mule_ring"))
    assert len({r["card_id"] for r in recs}) > 30
    assert len({r["device_id"] for r in recs}) <= 4
    assert {r["mcc"] for r in recs} == {4829}


def test_adaptive_policy_adapts_only_when_blocked():
    p = AdaptivePolicy()
    assert not any(p.observe(False) for _ in range(100))
    adapted = [p.observe(True) for _ in range(20)]
    # window held 50 allows: block rate crosses 30% on the 16th block (16/50 = 0.32)
    assert adapted.index(True) == 15 and sum(adapted) == 1 and p.level == 1
    assert p.amount_scale == pytest.approx(0.6) and p.rate_scale == pytest.approx(0.7)


def test_adaptive_campaign_lowers_amounts_and_rate(pop):
    camp = make(pop, "adaptive")
    before = run_campaign(camp, 10)
    assert camp.policy is not None
    for _ in range(4):
        for _ in range(20):
            camp.policy.observe(True)
    after = []
    for t in range(11_000, 21_000, 1000):
        after += camp.generate(t, 1.0)
    assert np.mean([r["amount"] for r in after]) < 0.3 * np.mean([r["amount"] for r in before])
    assert len(after) < 0.5 * len(before)


def test_campaign_respects_duration(pop):
    camp = make(pop, "card_testing", duration_s=5)
    assert camp.generate(6000, 1.0) == []


def test_chargeback_delay_compressed():
    rng = np.random.default_rng(0)
    delays = [chargeback_delay_ms(rng, CFG, "account_takeover") for _ in range(2000)]
    got = [d for d in delays if d is not None]
    per_day = CFG.simulator.seconds_per_sim_day * 1000
    assert 0.9 < len(got) / 2000 <= 1.0
    assert min(got) >= 1 * per_day and max(got) <= 30 * per_day
    normal = [chargeback_delay_ms(rng, CFG, None) for _ in range(5000)]
    assert sum(d is not None for d in normal) < 20


def test_attack_params_defaults():
    assert isinstance(CFG.attacks["mule_ring"], AttackParams)


def test_normal_traffic_has_legit_device_churn():
    pop = Population.build(7, 5000, 800, new_device_rate=0.05)
    rng = np.random.default_rng(0)
    cards = rng.integers(0, 5000, 20_000)
    ev = pop.normal_events(rng, cards, np.zeros(20_000, dtype=np.int64))
    ids = pop.device_id(cards, ev["device_slot"])
    fresh = np.char.startswith(ids.astype(str), "dn")
    assert 0.04 < fresh.mean() < 0.06
    assert len(set(ids[fresh])) == fresh.sum(), "one-off devices are not shared"
    own = Population.device_id(np.array([3]), np.array([1]))[0]
    assert own == "d00000007"
