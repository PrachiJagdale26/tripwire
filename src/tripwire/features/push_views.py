"""Push-source (streaming) feature views, written by the stream processor.

Each row is the state *after* the transaction at event_timestamp. Training joins at
txn_ts - 1 ms (state before the txn); the scorer reads the latest pushed state. Both
see the history up to but excluding the scored txn; see results/phase2.md.
"""

from feast import FeatureView, Field
from feast.types import Float32, Float64, Int64

from tripwire.features.common import (
    TTL_CARD_DEVICE,
    TTL_DEVICE,
    TTL_EMBEDDING,
    TTL_VELOCITY,
    card,
    device,
    push_source,
)

card_velocity = FeatureView(
    name="card_velocity",
    entities=[card],
    ttl=TTL_VELOCITY,
    schema=[
        Field(name="txn_count_1m", dtype=Int64),
        Field(name="txn_count_10m", dtype=Int64),
        Field(name="txn_count_1h", dtype=Int64),
        Field(name="txn_sum_1m", dtype=Float64),
        Field(name="txn_sum_10m", dtype=Float64),
        Field(name="txn_sum_1h", dtype=Float64),
        Field(name="distinct_merchants_1h", dtype=Int64),
        Field(name="velocity_as_of_ms", dtype=Int64),
    ],
    source=push_source("card_velocity"),
    online=True,
)

device_graph = FeatureView(
    name="device_graph",
    entities=[device],
    ttl=TTL_DEVICE,
    schema=[Field(name="cards_per_device_24h", dtype=Int64)],
    source=push_source("device_graph"),
    online=True,
)

card_device = FeatureView(
    name="card_device",
    entities=[card, device],
    ttl=TTL_CARD_DEVICE,
    schema=[Field(name="device_first_seen_ms", dtype=Int64)],
    source=push_source("card_device"),
    online=True,
)


# Phase 6: the card's sequence state after its latest txn (tripwire.embeddings). Pushed
# by the embedding pusher, off the scoring path. Offline rows are stamped with when the
# state became visible online, not with the txn time (see embeddings/sequences.py).
card_embedding = FeatureView(
    name="card_embedding",
    entities=[card],
    ttl=TTL_EMBEDDING,
    schema=[
        *[Field(name=f"emb_{i}", dtype=Float32) for i in range(16)],
        Field(name="embedding_as_of_ms", dtype=Int64),
    ],
    source=push_source("card_embedding"),
    online=True,
)
