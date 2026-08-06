"""Shared Avro consumer/producer construction for the streaming spine
consumers. Manual offset commit after the downstream write succeeds
(spec section 4.4) -- callers control exactly when `consumer.commit()`
runs; this module doesn't do it automatically.
"""

from __future__ import annotations

from pathlib import Path

from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer

_REPO_ROOT = Path(__file__).resolve().parent.parent.parent


def schema_path(name: str) -> str:
    return str(_REPO_ROOT / "schemas" / "avro" / name)


def make_consumer(group_id: str, bootstrap_servers: str = "localhost:9092") -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,  # manual commit after downstream write succeeds, spec section 4.4
        }
    )


def make_avro_deserializer(schema_registry_url: str, schema_file: str) -> AvroDeserializer:
    registry = SchemaRegistryClient({"url": schema_registry_url})
    with open(schema_file, encoding="utf-8") as f:
        schema_json = f.read()
    return AvroDeserializer(registry, schema_json)


def make_avro_producer_pair(
    schema_registry_url: str,
    schema_file: str,
    bootstrap_servers: str = "localhost:9092",
) -> tuple[Producer, AvroSerializer]:
    registry = SchemaRegistryClient({"url": schema_registry_url})
    with open(schema_file, encoding="utf-8") as f:
        schema_json = f.read()
    serializer = AvroSerializer(registry, schema_json)
    producer = Producer({"bootstrap.servers": bootstrap_servers})
    return producer, serializer
