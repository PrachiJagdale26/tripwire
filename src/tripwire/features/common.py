"""Shared Feast definitions: data paths, entities and sources."""

from datetime import timedelta

from feast import Entity, FileSource, PushSource, ValueType

# Relative to this repo directory (Feast resolves it against repo_path), so the same
# registry works in containers (/app/data) and from a laptop checkout (./data).
OFFLINE = "../../../data/offline"

card = Entity(name="card", join_keys=["card_id"], value_type=ValueType.STRING)
device = Entity(name="device", join_keys=["device_id"], value_type=ValueType.STRING)


def file_source(name: str) -> FileSource:
    return FileSource(
        name=f"{name}_file", path=f"{OFFLINE}/{name}", timestamp_field="event_timestamp"
    )


def push_source(name: str) -> PushSource:
    return PushSource(name=f"{name}_push", batch_source=file_source(name))


TTL_VELOCITY = timedelta(hours=2)
TTL_DEVICE = timedelta(hours=25)
# No expiry: a card_device row is written once, at the pair's first use, and stamped
# with that time. A 30-day TTL expired pairs first seen early in the history offline,
# while Redis kept serving them: 9.0% of normal training rows read is_new_device = 1
# against 3% real (found in Phase 6, results/phase6.md). timedelta(0) = no TTL in Feast.
TTL_CARD_DEVICE = timedelta(0)
TTL_PROFILE = timedelta(days=35)
TTL_EMBEDDING = timedelta(days=35)  # a quiet card keeps its sequence state
