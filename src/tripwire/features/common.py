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
TTL_CARD_DEVICE = timedelta(days=30)
TTL_PROFILE = timedelta(days=35)
