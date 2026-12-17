"""Raw Redis fraud primitives, in the fp:* namespace (Feast keeps its own keys).

fp:card:{card}:txns          ZSET   member "txn_id|amount", score = event ms. Exact
                                    sliding windows: trim older than 1h, range-read.
fp:card:{card}:merch:{b}     HLL    distinct merchants in 10-minute bucket b.
fp:dev:{device}:cards        SET    cards seen on the device: a one-hop graph feature.
fp:card:{card}:devices       SET    devices the card has used: drives is_new_device.
fp:bf:compromised_devices    BLOOM  devices tied to confirmed fraud (chargebacks).

Every key has a TTL, so stale signals disappear on their own.
"""

from __future__ import annotations

from typing import Any

import redis

from tripwire.stream.windows import HLL_BUCKETS, HOUR, bucket, velocity_from_window

BLOOM_KEY = "fp:bf:compromised_devices"
DEFAULT_TTL = {
    "card_txns": 3700,
    "merchant_hll": 4200,
    "device_cards": 86_400,
    "card_devices": 2_592_000,
    "bloom": 2_592_000,
}


class Primitives:
    def __init__(self, r: redis.Redis, ttl_s: dict[str, int] | None = None) -> None:
        self.r = r
        self.ttl = {**DEFAULT_TTL, **(ttl_s or {})}

    def ensure_bloom(self, capacity: int = 1_000_000, error: float = 0.001) -> None:
        if not self.r.exists(BLOOM_KEY):
            try:
                self.r.execute_command("BF.RESERVE", BLOOM_KEY, error, capacity)
                self.r.expire(BLOOM_KEY, self.ttl["bloom"])  # rotated monthly, not refreshed
            except redis.ResponseError:
                pass  # created concurrently

    def mark_compromised(self, devices: list[str]) -> None:
        if devices:
            self.ensure_bloom()
            self.r.execute_command("BF.MADD", BLOOM_KEY, *devices)

    def is_compromised(self, devices: list[str]) -> list[bool]:
        if not devices or not self.r.exists(BLOOM_KEY):
            return [False] * len(devices)
        return [bool(x) for x in self.r.execute_command("BF.MEXISTS", BLOOM_KEY, *devices)]

    def apply(self, txns: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Write a batch of txns to the primitives, then read back each txn's features.

        Returns one dict per txn: velocity features, distinct_merchants_1h,
        cards_per_device_24h and new_card_device (True the first time a card uses
        a device).
        """
        t = self.ttl
        w = self.r.pipeline(transaction=False)
        for x in txns:
            c, d, ts = x["card_id"], x["device_id"], x["event_ts_ms"]
            k = f"fp:card:{c}:txns"
            w.zadd(k, {f"{x['txn_id']}|{x['amount']}": ts})
            w.zremrangebyscore(k, "-inf", ts - HOUR)
            w.expire(k, t["card_txns"])
            h = f"fp:card:{c}:merch:{bucket(ts)}"
            w.pfadd(h, x["merchant_id"])
            w.expire(h, t["merchant_hll"])
            w.sadd(f"fp:dev:{d}:cards", c)
            w.expire(f"fp:dev:{d}:cards", t["device_cards"])
            w.sadd(f"fp:card:{c}:devices", d)  # result: 1 = first time
            w.expire(f"fp:card:{c}:devices", t["card_devices"])
        written = w.execute()
        per_txn = 9  # commands queued per txn above; SADD card->devices is index 7
        new_pair = [bool(written[i * per_txn + 7]) for i in range(len(txns))]

        rd = self.r.pipeline(transaction=False)
        for x in txns:
            c, ts = x["card_id"], x["event_ts_ms"]
            rd.zrangebyscore(f"fp:card:{c}:txns", ts - HOUR + 1, ts, withscores=True)
            rd.pfcount(*[f"fp:card:{c}:merch:{bucket(ts) - i}" for i in range(HLL_BUCKETS)])
            rd.scard(f"fp:dev:{x['device_id']}:cards")
        read = rd.execute()
        out = []
        for i, x in enumerate(txns):
            window = [(int(s), float(m.split(b"|")[1])) for m, s in read[i * 3]]
            feats: dict[str, Any] = dict(velocity_from_window(x["event_ts_ms"], window))
            feats["distinct_merchants_1h"] = int(read[i * 3 + 1])
            feats["cards_per_device_24h"] = int(read[i * 3 + 2])
            feats["new_card_device"] = new_pair[i]
            out.append(feats)
        return out

    def seed_card_devices(self, pairs: list[tuple[str, str]]) -> None:
        p = self.r.pipeline(transaction=False)
        for n, (c, d) in enumerate(pairs, 1):
            p.sadd(f"fp:card:{c}:devices", d)
            p.expire(f"fp:card:{c}:devices", self.ttl["card_devices"])
            if n % 5000 == 0:
                p.execute()
        p.execute()
