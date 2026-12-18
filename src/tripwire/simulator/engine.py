"""Live simulator: paces normal traffic to a target TPS, runs attack campaigns,
writes ground truth to `attacks`, and releases delayed chargebacks.

Threads: the main loop owns the producer and Redis client; a second thread owns the
`decisions` consumer (adaptive attacker feedback). No Kafka client is shared.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections import OrderedDict
from typing import Any

import numpy as np
import redis
from confluent_kafka import Consumer, Producer
from prometheus_client import Counter, Gauge

from tripwire.common.config import AttackParams, Config
from tripwire.common.grafana import annotate
from tripwire.common.schemas import dumps
from tripwire.simulator.attacks import ATTACK_TYPES, Campaign
from tripwire.simulator.population import Population, txn_ids

log = logging.getLogger("tripwire.simulator")

EVENTS = Counter("tripwire_sim_events_total", "Transactions produced", ["kind", "attack_type"])
CHARGEBACKS = Counter("tripwire_sim_chargebacks_total", "Chargebacks released", ["source"])
TARGET_TPS = Gauge("tripwire_sim_target_tps", "Configured normal-traffic TPS")
ACTIVE = Gauge("tripwire_sim_active_campaigns", "Running campaigns", ["attack_type"])
ADAPT_LEVEL = Gauge("tripwire_sim_adaptive_level", "Adaptive attacker evasion level")
CB_KEY = "sim:chargebacks"


def chargeback_delay_ms(
    rng: np.random.Generator, cfg: Config, attack_type: str | None
) -> int | None:
    """Delay until this txn's chargeback arrives (wall ms), or None if never disputed."""
    cb = cfg.simulator.chargeback
    p = cb.attack_prob.get(attack_type, 0.0) if attack_type else cb.normal_prob
    if rng.random() >= p:
        return None
    days = rng.uniform(cb.min_days, cb.max_days)
    return int(days * cfg.simulator.seconds_per_sim_day * 1000)


def live_rng(seed: int) -> np.random.Generator:
    """The live stream's generator: the population stays fixed by `seed`, but each run
    draws fresh entropy. Seeded alone, every restart replayed the previous run's txn ids,
    and the decision log (ON CONFLICT DO NOTHING) silently dropped the repeats."""
    return np.random.default_rng([seed + 1, time.time_ns()])


class Simulator:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        s = cfg.simulator
        self.pop = Population.build(s.seed, s.n_cards, s.n_merchants, s.normal_new_device_rate)
        self.rng = live_rng(s.seed)
        self.tps = s.tps
        self.campaigns: dict[str, Campaign] = {}
        self.lock = threading.Lock()
        self.producer = Producer(
            {"bootstrap.servers": cfg.kafka.bootstrap, "linger.ms": 5, "compression.type": "lz4"}
        )
        self.redis = redis.Redis(host=cfg.redis.host, port=cfg.redis.port)
        self._hour = -1
        self._cum = np.empty(0)
        self.adaptive_txns: OrderedDict[str, str] = OrderedDict()  # txn_id -> campaign_id
        TARGET_TPS.set(self.tps)

    # ---- control (called from API threads) ------------------------------------------
    def launch(
        self,
        attack_type: str,
        overrides: dict[str, Any] | None = None,
        start_level: int = 0,
        hold: bool = False,
    ) -> Campaign:
        if attack_type not in ATTACK_TYPES:
            raise ValueError(f"unknown attack type {attack_type!r}")
        params = self.cfg.attacks.get(attack_type, AttackParams()).model_copy(
            update=overrides or {}
        )
        seed = int(self.rng.integers(0, 2**31))
        camp = Campaign(
            attack_type, params, int(time.time() * 1000), self.pop, np.random.default_rng(seed)
        )
        if camp.policy is not None:
            camp.policy.level, camp.policy.hold = start_level, hold
            ADAPT_LEVEL.set(start_level)  # otherwise only set when the attacker climbs
        with self.lock:
            self.campaigns[camp.campaign_id] = camp
        log.info("launched %s %s", camp.campaign_id, params.model_dump())
        try:
            annotate(
                self.cfg.grafana,
                f"Attack launched: {attack_type} ({camp.campaign_id})",
                "attack",
                [attack_type],
            )
        except Exception as exc:  # noqa: BLE001 - an annotation failure must not block an attack
            log.warning("annotation failed: %s", exc)
        return camp

    def stop(self, campaign_id: str) -> bool:
        with self.lock:
            camp = self.campaigns.get(campaign_id)
        if camp:
            camp.stopped = True
        return camp is not None

    def set_tps(self, tps: float) -> None:
        self.tps = tps
        TARGET_TPS.set(tps)

    # ---- generation ---------------------------------------------------------------
    def _cards_for_hour(self, n: int, now_ms: int) -> np.ndarray:
        hour = int(now_ms // 3_600_000) % 24
        if hour != self._hour:
            self._cum = np.cumsum(self.pop.hour_weights(hour + 0.5))
            self._hour = hour
        return np.searchsorted(self._cum, self.rng.random(n) * self._cum[-1])

    def normal_batch(self, now_ms: int, dt_s: float) -> list[dict[str, Any]]:
        n = int(self.rng.poisson(self.tps * dt_s))
        if n == 0:
            return []
        cards = self._cards_for_hour(n, now_ms)
        ts = now_ms - (self.rng.random(n) * dt_s * 1000).astype(np.int64)
        ev = self.pop.normal_events(self.rng, cards, np.sort(ts))
        return self.pop.to_records(ev, txn_ids(self.rng, n))

    def tick(self, now_ms: int, dt_s: float) -> int:
        out: list[tuple[dict[str, Any], str | None, str | None]] = [
            (r, None, None) for r in self.normal_batch(now_ms, dt_s)
        ]
        with self.lock:
            camps = list(self.campaigns.values())
        for camp in camps:
            for r in camp.generate(now_ms, dt_s):
                out.append((r, camp.attack_type, camp.campaign_id))
                if camp.attack_type == "adaptive":
                    self.adaptive_txns[r["txn_id"]] = camp.campaign_id
        while len(self.adaptive_txns) > 200_000:
            self.adaptive_txns.popitem(last=False)

        pipe = self.redis.pipeline(transaction=False)
        for rec, attack_type, camp_id in out:
            self.producer.produce("transactions", dumps(rec), key=rec["card_id"])
            EVENTS.labels("attack" if attack_type else "normal", attack_type or "").inc()
            if attack_type:
                self.producer.produce(
                    "attacks",
                    dumps(
                        {
                            "txn_id": rec["txn_id"],
                            "campaign_id": camp_id,
                            "attack_type": attack_type,
                            "event_ts_ms": rec["event_ts_ms"],
                        }
                    ),
                )
            delay = chargeback_delay_ms(self.rng, self.cfg, attack_type)
            if delay is not None:
                cb = {
                    "txn_id": rec["txn_id"],
                    "card_id": rec["card_id"],
                    "device_id": rec["device_id"],
                    "amount": rec["amount"],
                    "event_ts_ms": rec["event_ts_ms"],
                    "chargeback_ts_ms": rec["event_ts_ms"] + delay,
                    "source": "attack" if attack_type else "dispute",
                }
                pipe.zadd(CB_KEY, {json.dumps(cb): cb["chargeback_ts_ms"]})
        pipe.execute()
        self.release_chargebacks(now_ms)
        self.producer.poll(0)
        for t in ATTACK_TYPES:
            ACTIVE.labels(t).set(sum(c.active(now_ms) and c.attack_type == t for c in camps))
        return len(out)

    def release_chargebacks(self, now_ms: int) -> int:
        due = self.redis.zrangebyscore(CB_KEY, "-inf", now_ms, start=0, num=2000)
        if not due:
            return 0
        self.redis.zrem(CB_KEY, *due)
        for raw in due:
            cb = json.loads(raw)
            self.producer.produce("chargebacks", dumps(cb), key=cb["card_id"])
            CHARGEBACKS.labels(cb["source"]).inc()
        return len(due)

    def run(self, tick_s: float = 0.05) -> None:
        last = time.monotonic()
        while True:
            time.sleep(max(0.0, tick_s - (time.monotonic() - last)))
            now = time.monotonic()
            dt, last = min(now - last, 1.0), now
            self.tick(int(time.time() * 1000), dt)

    # ---- adaptive feedback (own thread, own consumer) -----------------------------
    def follow_decisions(self) -> None:
        consumer = Consumer(
            {
                "bootstrap.servers": self.cfg.kafka.bootstrap,
                "group.id": "adaptive-attacker",
                "auto.offset.reset": "latest",
            }
        )
        consumer.subscribe(["decisions"])
        while True:
            msg = consumer.poll(0.5)
            if msg is None or msg.error():
                continue
            try:
                d = json.loads(msg.value())
            except ValueError:
                continue
            camp_id = self.adaptive_txns.get(d.get("txn_id", ""))
            camp = self.campaigns.get(camp_id) if camp_id else None
            caught = d.get("decision") != "ALLOW"
            if camp and camp.policy and camp.policy.observe(caught, time.monotonic()):
                level, name = camp.policy.level, camp.policy.name
                ADAPT_LEVEL.set(level)
                log.info("adaptive %s evolved to level %d (%s)", camp_id, level, name)
                try:
                    annotate(
                        self.cfg.grafana,
                        f"Adaptive attacker evolved to level {level}: {name}",
                        "attack",
                        ["adaptive", name],
                    )
                except Exception as exc:  # noqa: BLE001
                    log.warning("annotation failed: %s", exc)
