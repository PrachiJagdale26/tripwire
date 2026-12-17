"""Event schemas on Kafka (JSON). Validation is hand-written for speed: the stream
processor validates every transaction, and anything malformed goes to the DLQ."""

from __future__ import annotations

import json
from typing import Any

TXN_FIELDS: dict[str, tuple[type, ...]] = {
    "txn_id": (str,),
    "event_ts_ms": (int,),
    "card_id": (str,),
    "account_id": (str,),
    "device_id": (str,),
    "ip": (str,),
    "merchant_id": (str,),
    "mcc": (int,),
    "amount": (float, int),
    "lat": (float, int),
    "lon": (float, int),
    "channel": (str,),
}


class MalformedEvent(ValueError):
    pass


def parse_transaction(raw: bytes | None) -> dict[str, Any]:
    """Decode and validate one transaction; raise MalformedEvent with the reason."""
    if raw is None:
        raise MalformedEvent("empty message")
    try:
        txn = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MalformedEvent(f"not JSON: {exc}") from exc
    if not isinstance(txn, dict):
        raise MalformedEvent("not a JSON object")
    for name, types in TXN_FIELDS.items():
        value = txn.get(name)
        if value is None:
            raise MalformedEvent(f"missing {name}")
        if not isinstance(value, types) or isinstance(value, bool):
            raise MalformedEvent(f"bad type for {name}: {type(value).__name__}")
    if txn["amount"] <= 0 or txn["amount"] > 1_000_000:
        raise MalformedEvent(f"amount out of range: {txn['amount']}")
    txn["amount"] = float(txn["amount"])
    return txn


def dumps(event: dict[str, Any]) -> bytes:
    return json.dumps(event, separators=(",", ":")).encode()
