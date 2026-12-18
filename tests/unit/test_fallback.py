"""Rules fallback (in-process state only) and the feature-fetch circuit breaker."""

import time

import pytest

from tripwire.scorer import core
from tripwire.scorer.fallback import VERSION, RuleState

T0 = 1_800_000_000_000


def txn(i, card="c1", device="d1", merchant=None, amount=20.0, ts=None):
    return {
        "txn_id": f"t{i}", "card_id": card, "device_id": device,
        "merchant_id": merchant or f"m{i}", "amount": amount,
        "event_ts_ms": ts if ts is not None else T0 + i * 1000,
    }  # fmt: skip


def feed(rules, txns):
    out = []
    for t in txns:
        rules.observe(t)
        out.append(rules.decide(t))
    return out


def test_normal_card_is_allowed_and_state_excludes_current_txn():
    rules = RuleState()
    verdicts = feed(rules, [txn(i, ts=T0 + i * 600_000) for i in range(5)])  # every 10 min
    assert {v for v, _ in verdicts} == {"ALLOW"}
    assert rules.signals(txn(4, ts=T0 + 4 * 600_000))["txns_10m"] == 0


def test_card_testing_burst_is_blocked():
    verdicts = feed(RuleState(), [txn(i, ts=T0 + i * 2000) for i in range(8)])  # 1 every 2 s
    assert verdicts[4][0] == "ALLOW" and verdicts[5][0] == "BLOCK"
    assert verdicts[5][1][0]["feature"] == "rule:txns_1m"


def test_shared_device_across_cards_is_blocked():
    verdicts = feed(RuleState(), [txn(i, card=f"c{i}", device="dx", ts=T0 + i * 60_000)
                                  for i in range(7)])  # fmt: skip
    assert verdicts[4][0] == "ALLOW" and verdicts[5][0] == "BLOCK"


def test_blocked_device_stays_blocked_and_old_state_is_swept():
    rules = RuleState()
    rules.record_block("dbad", T0)
    rules.observe(txn(1, card="c9", device="dbad", ts=T0 + 5000))
    assert rules.decide(txn(1, card="c9", device="dbad", ts=T0 + 5000))[0] == "BLOCK"
    rules.observe(txn(2, ts=T0 + 25 * 3_600_000))  # a day later: sweep runs
    assert "dbad" not in rules.blocked_devices and "c9" not in rules.cards


class SlowStore:
    def __init__(self, delay_s):
        self.delay_s, self.calls = delay_s, 0

    def get_online_features(self, features, entity_rows):
        self.calls += 1
        time.sleep(self.delay_s)
        raise AssertionError("not reached in these tests")


def test_breaker_trips_after_misses_and_skips_redis_while_open():
    store = SlowStore(0.2)
    f = core.Fetcher(store, budget_s=0.01, trip_after=3, cooldown_s=0.5)
    whys = [f.fetch([{}])[1] for _ in range(3)]
    assert whys == ["feature_store_timeout"] * 3
    calls = store.calls
    start = time.perf_counter()
    assert f.fetch([{}]) == (None, "breaker_open")
    assert time.perf_counter() - start < 0.005, "open breaker answers at once"
    assert store.calls == calls, "Redis untouched while open"
    time.sleep(0.55)
    assert f.fetch([{}])[1] == "feature_store_timeout", "half-open probe"
    assert f.fetch([{}])[1] == "breaker_open", "one more miss re-opens it"


def test_failed_fetch_scores_batch_with_rules_degraded():
    f = core.Fetcher(SlowStore(0.2), budget_s=0.01)
    rules = RuleState()
    batch = [txn(i, ts=T0 + i * 1000) for i in range(3)]
    for t in batch:
        rules.observe(t)
    out, _ = core.score_batch(f, model=None, txns=batch, rules=rules)
    assert [d["model_version"] for d in out] == [VERSION] * 3
    assert all(d["degraded"] and d["degraded_reason"] == "feature_store_timeout" for d in out)
    with pytest.raises(RuntimeError):
        core.score_batch(f, model=None, txns=batch, rules=None)
