"""Broker-free, dependency-free unit tests for the lake object layout."""

from app.paths import object_key, partition_prefix


def test_partition_prefix_is_hive_style():
    assert partition_prefix("transactions", "2026-06-25") == "transactions/dt=2026-06-25"


def test_object_key_lands_in_partition_with_extension():
    key = object_key("transactions", "2026-06-25", "parquet")
    assert key.startswith("transactions/dt=2026-06-25/part-")
    assert key.endswith(".parquet")


def test_object_keys_are_unique():
    keys = {object_key("transactions", "2026-06-25", "parquet") for _ in range(100)}
    assert len(keys) == 100  # no collisions across a batch of part files
