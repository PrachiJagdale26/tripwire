"""Batch feature view: 30-day spend profile per card (built by tripwire.stream.batch_profile)."""

from feast import FeatureView, Field
from feast.types import Float64, Int64

from tripwire.features.common import TTL_PROFILE, card, file_source

card_profile_30d = FeatureView(
    name="card_profile_30d",
    entities=[card],
    ttl=TTL_PROFILE,
    schema=[
        Field(name="amt_mean", dtype=Float64),
        Field(name="amt_std", dtype=Float64),
        Field(name="top_mcc_1", dtype=Int64),
        Field(name="top_mcc_2", dtype=Int64),
        Field(name="top_mcc_3", dtype=Int64),
        Field(name="active_hour_mean", dtype=Float64),  # circular mean, hours UTC
        Field(name="active_hour_std", dtype=Float64),  # circular std, hours
        Field(name="txn_count_30d", dtype=Int64),
    ],
    source=file_source("card_profile"),
    online=True,
)
