# Phase 2 results: simulator + stream processor

Run on 2026-12-17 in the same cloud dev container as Phase 1, **not a laptop**:
4 × Intel Xeon @ 2.30 GHz, 15 GB RAM, everything (Kafka, Redis, Postgres, Prometheus, Grafana,
simulator, stream processor) on that one host. Run logs: `results/phase2-run.json` (throughput),
`results/phase2-integration.log` (acceptance suite incl. feature separation), screenshot
`results/phase2-sre-dashboard.png`.

## Acceptance checks

| Check | Result |
|---|---|
| `make check` (ruff + 33 unit tests) | pass |
| Same seed → identical events (`test_same_seed_same_events`) | pass |
| `make up` from a clean state (`make clean`), backfill included | all services healthy, 5 m 48.7 s |
| `make test-integration` (6 Phase 1 + 10 Phase 2 checks) | 16/16 pass, 142 s |
| Stream keeps up with the simulator at 200 TPS | pass |
| Parquet landing (`data/offline/live-*.parquet`) | pass |
| Malformed event → `transactions.dlq` with `error`/`source` headers | pass |
| Chargeback → compromised device in RedisBloom, key has TTL | pass |
| Each attack moves its intended feature (table below) | pass, 3 attacks |
| Attack launch writes a Grafana annotation | pass |
| Backfill point-in-time: training join at T−1 ms never sees the txn's own update | pass |
| Pause the stream processor → `FeatureViewStale` fires; unpause → clears | pass, caught up at ~694 events/s |

## Sustained throughput (`scripts/measure_stream.py`, 90 s per level, 1-minute windows)

| Target TPS | Produced/s | Consumed/s | Max lag (1 m) | Batch p99 | Event → features p50 | p99 | Feast push p99 (card_velocity) | Stream CPU |
|---|---|---|---|---|---|---|---|---|
| 200 | 200.9 | 200.4 | 8 | 7.9 ms | 69 ms | 233 ms | 24.8 ms | 16.8 % |
| 500 | 500.2 | 499.4 | 27 | 10.7 ms | 73 ms | 240 ms | 33.4 ms | 16.5 % |
| 1000 | 1000.2 | 998.0 | 63 | 24.6 ms | 80 ms | 248 ms | 71.5 ms | 22.5 % |

"Event → features" is event timestamp to the Feast push that contains it. It is dominated by the
200 ms push interval (micro-batching), not by processing: batch p99 stays under 25 ms at 1000 TPS.
Lag never exceeded 63 messages. I did not push past 1000 TPS.

## Attack → feature separation (from `results/phase2-integration.log`)

Three campaigns launched concurrently for 40 s; online features read back from Feast.

| Attack | Feature | Attack | Normal | Comparison |
|---|---|---|---|---|
| card_testing | distinct_merchants_1h | 35 | 13 | attack median vs normal p95 |
| card_testing | txn_count_10m | 33.5 | 5 | attack median vs normal p95 |
| mule_ring | cards_per_device_24h | 47 | 1 | attack **min** vs normal p99 |
| account_takeover | is_new_device | 100 % | 0 % | share true |
| account_takeover | amount_zscore | 14.3 | 0.47 | attack median vs normal median \|z\| |

Normal cards are busy (hot population, ~58 txns/card/day), which is why card-testing is compared
to the normal p95 rather than the median.

## Backfill and Feast

| What | Measured |
|---|---|
| Population build (300k cards, 20k merchants) | 0.09 s |
| Event generation | 9,004,112 history + 2,904,957 window txns (27,377 attack) in 42.0 s |
| Offline feature computation (same window code as the stream) | 81.4 s |
| Online store + Redis seeding | 136.2 s |
| Backfill total | 312.3 s |
| Feast online fetch incl. python-mode ODFV (host spike) | p50 0.79 ms, p95 1.12 ms, p99 1.28 ms |
| Feast online fetch, stored features only | p50 0.46 ms |

The ODFV number is the D4 check: python-mode on-demand features fit the 50 ms budget with room.
Phase 3 re-measures this inside the scorer.

## What broke and how it was fixed

1. **ODFV failed to load in other processes.** Feast pickles the UDF by module reference
   (`on_demand`), so readers outside the feature repo could not unpickle it. `get_store()` puts the
   repo on `sys.path` before building the store.
2. **Live stream ran before backfill.** The Redis online store keeps the newer timestamp, so live
   "device first seen" rows won and the backfill's older ones were dropped: every device looked new.
   Backfill now runs inside `init`, before the simulator starts; verified from a clean state.
3. **`is_new_device` was only true for the first txn.** Changed to "first seen on this card less than
   24 h before the txn", the same definition offline and online.
4. **Backfill deleted the live parquet directory.** It now replaces only its own files.
5. **Dask offline store crashes** on mixed ms/ns timestamp units and when no entity row matches a
   view. Profile timestamps normalised to ns; Phase 3 training must guard the no-match case.
6. **Stall alert could not fire.** When the processor is paused the freshness series disappears, so
   the alert uses `max_over_time` over 10 minutes.
7. **Prometheus missed new scrape targets** after `make up`: the Makefile now reloads it.
8. **Redis primitives off by one** (9 commands per txn, not 10) misread the "new device pair" result.

## Known limits carried into Phase 3

- Online velocity values can be stale when a card goes quiet (TTL 2 h). The scorer will zero a
  window when `txn_ts − velocity_as_of_ms` exceeds the window length, the same rule used offline.
- The "Event → features" panel shows 30 s spikes: those are the stall-alert test pausing the
  processor, capped at the histogram's top bucket.
- `card_device` freshness saws upward on the dashboard by design: it only pushes on a new
  card/device pair, so it is excluded from the stale alert.
