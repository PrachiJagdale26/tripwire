"""On-demand features, computed at request time from the txn plus stored features.

Python mode (not pandas) keeps per-request overhead low: decision D4.
"""

from typing import Any

from feast import Field, RequestSource
from feast.on_demand_feature_view import on_demand_feature_view
from feast.types import Float64, Int64

from tripwire.features.batch_views import card_profile_30d
from tripwire.features.push_views import card_device

NEW_DEVICE_MS = 24 * 3_600_000

txn_request = RequestSource(
    name="txn_request",
    schema=[Field(name="amount", dtype=Float64), Field(name="txn_ts_ms", dtype=Int64)],
)


def hour_gap(hour: float, mean: float) -> float:
    """Circular distance between two hours of day, in hours (0..12)."""
    d = abs(hour - mean) % 24
    return min(d, 24 - d)


def txn_derived_row(
    amount: float,
    txn_ts_ms: int,
    amt_mean: float | None,
    amt_std: float | None,
    hour_mean: float | None,
    hour_std: float | None,
    first_seen_ms: int | None,
) -> dict[str, Any]:
    hour = (txn_ts_ms / 3_600_000) % 24
    ratio = amount / amt_mean if amt_mean else None
    z = (amount - amt_mean) / max(amt_std, 1.0) if amt_mean is not None and amt_std else None
    hdev = (
        hour_gap(hour, hour_mean) / max(hour_std, 0.5)
        if hour_mean is not None and hour_std is not None
        else None
    )
    # New = this card first used this device less than 24h ago (or never, if the
    # processor has not caught up yet). A takeover device stays "new" for its whole
    # session, not just for its first transaction.
    new_dev = 1 if first_seen_ms is None or txn_ts_ms - first_seen_ms < NEW_DEVICE_MS else 0
    return {
        "amount_ratio": ratio,
        "amount_zscore": z,
        "hour_deviation": hdev,
        "is_new_device": new_dev,
    }


@on_demand_feature_view(
    sources=[card_profile_30d, card_device, txn_request],
    schema=[
        Field(name="amount_ratio", dtype=Float64),
        Field(name="amount_zscore", dtype=Float64),
        Field(name="hour_deviation", dtype=Float64),
        Field(name="is_new_device", dtype=Int64),
    ],
    mode="python",
)
def txn_derived(inputs: dict[str, Any]) -> dict[str, Any]:
    keys = ["amount_ratio", "amount_zscore", "hour_deviation", "is_new_device"]
    out: dict[str, list[Any]] = {k: [] for k in keys}
    for i in range(len(inputs["amount"])):
        row = txn_derived_row(
            inputs["amount"][i],
            inputs["txn_ts_ms"][i],
            inputs["amt_mean"][i],
            inputs["amt_std"][i],
            inputs["active_hour_mean"][i],
            inputs["active_hour_std"][i],
            inputs["device_first_seen_ms"][i],
        )
        for k in keys:
            out[k].append(row[k])
    return out
