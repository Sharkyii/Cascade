"""Kafka consumer: news.resolved.v1 -> Postgres cascade.resolved_news.

One row per content_hash, inserted with ON CONFLICT (content_hash) DO
NOTHING. That makes the write idempotent: the at-least-once delivery in
kafka_io.py can hand this sink the same message twice, and replaying the
whole topic from offset 0 adds no rows. Table and indexes:
postgres/init/003_resolved_news.sql.

Failure handling (see dlq.py):
  * Postgres down -> RedeliverLater: offset not committed, retried until
    Postgres is back. Nothing goes to the DLQ for an outage.
  * Postgres rejects the row (bad data) -> BadMessage -> news.resolved.v1.dlq.

    python -m services.streaming.postgres_sink
    python -m services.streaming.postgres_sink --max-messages 50
    python -m services.streaming.postgres_sink --group-id replay-$(date +%s)   # replay from offset 0
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime, timezone

import psycopg
from confluent_kafka.serialization import MessageField, SerializationContext

from services.streaming.dlq import BadMessage, DeadLetterQueue, with_retries_and_dlq
from services.streaming.kafka_io import (
    RedeliverLater,
    consume_loop,
    make_avro_deserializer,
    make_consumer,
    make_producer,
    schema_path,
)

logger = logging.getLogger("postgres_sink")

SOURCE_TOPIC = "news.resolved.v1"
GROUP_ID = "cascade-postgres-sink"

INSERT_SQL = """
INSERT INTO cascade.resolved_news (
    content_hash, cluster_id, primary_isin, mentioned_isins, entity_confidence,
    resolution_method, title, body, published_ts, ingested_ts, event_ts
) VALUES (
    %(content_hash)s, %(cluster_id)s, %(primary_isin)s, %(mentioned_isins)s, %(entity_confidence)s,
    %(resolution_method)s, %(title)s, %(body)s, %(published_ts)s, %(ingested_ts)s, %(event_ts)s
)
ON CONFLICT (content_hash) DO NOTHING
"""


def database_url() -> str:
    return os.environ.get("DATABASE_URL", "postgresql://cascade:cascade_local_dev@localhost:5432/cascade")


def _ts(value) -> datetime | None:
    """Avro timestamp-millis arrives as a datetime from the deserializer,
    but accept epoch millis too."""
    if value is None or isinstance(value, datetime):
        return value
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc)


def to_row(value: dict) -> dict:
    """news.resolved.v1 record -> resolved_news row. A missing field raises
    KeyError, which sends the message to the DLQ."""
    return {
        "content_hash": value["content_hash"],
        "cluster_id": value["cluster_id"],
        "primary_isin": value["primary_isin"],
        "mentioned_isins": list(value["mentioned_isins"]),
        "entity_confidence": value["entity_confidence"],
        "resolution_method": value["resolution_method"],
        "title": value["title"],
        "body": value["body"],
        "published_ts": _ts(value["published_ts"]),
        "ingested_ts": _ts(value["ingested_ts"]),
        "event_ts": _ts(value.get("event_ts")),
    }


class PostgresWriter:
    """Holds one connection and reconnects after an outage."""

    def __init__(self, dsn: str):
        self.dsn = dsn
        self.conn: psycopg.Connection | None = None

    def _connection(self) -> psycopg.Connection:
        if self.conn is None or self.conn.closed:
            self.conn = psycopg.connect(self.dsn, connect_timeout=5)
        return self.conn

    def insert(self, row: dict) -> bool:
        """Returns True if a new row was written, False if content_hash was
        already there."""
        try:
            conn = self._connection()
            with conn.cursor() as cur:
                cur.execute(INSERT_SQL, row)
                inserted = cur.rowcount == 1
            conn.commit()
            return inserted
        except psycopg.OperationalError as exc:
            self.close()
            raise RedeliverLater(f"Postgres unavailable: {exc}") from exc
        except (psycopg.DataError, psycopg.IntegrityError) as exc:
            self.conn.rollback()
            raise BadMessage(f"Postgres rejected row {row.get('content_hash')}: {exc}") from exc

    def close(self) -> None:
        if self.conn is not None:
            try:
                self.conn.close()
            except psycopg.Error:
                pass
            self.conn = None


def run(
    bootstrap_servers: str = "localhost:9092",
    schema_registry_url: str = "http://localhost:8081",
    max_messages: int | None = None,
    poll_timeout: float = 2.0,
    group_id: str = GROUP_ID,
    dsn: str | None = None,
) -> dict:
    consumer = make_consumer(group_id, bootstrap_servers)
    consumer.subscribe([SOURCE_TOPIC])
    deserializer = make_avro_deserializer(schema_registry_url, schema_path("news_resolved_v1.avsc"))
    dlq = DeadLetterQueue(make_producer(bootstrap_servers), SOURCE_TOPIC, group_id)
    writer = PostgresWriter(dsn or database_url())
    stats = {"processed": 0, "inserted": 0, "already_present": 0, "dlq": 0}

    def handle(msg) -> None:
        value = deserializer(msg.value(), SerializationContext(SOURCE_TOPIC, MessageField.VALUE))
        if value is None:
            raise BadMessage("empty message value")
        if writer.insert(to_row(value)):
            stats["inserted"] += 1
        else:
            stats["already_present"] += 1

    try:
        stats["processed"] = consume_loop(consumer, with_retries_and_dlq(handle, dlq), max_messages, poll_timeout)
    finally:
        consumer.close()
        writer.close()

    stats["dlq"] = dlq.sent
    logger.info(
        "processed %(processed)d message(s): %(inserted)d inserted, "
        "%(already_present)d already present, %(dlq)d sent to DLQ",
        stats,
    )
    return stats


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--schema-registry-url", default="http://localhost:8081")
    parser.add_argument("--max-messages", type=int, default=None)
    parser.add_argument("--group-id", default=GROUP_ID)
    args = parser.parse_args()
    run(args.bootstrap_servers, args.schema_registry_url, args.max_messages, group_id=args.group_id)


if __name__ == "__main__":
    main()
