"""Send synthetic test messages to news.raw.v1, for demos and for testing
the pipeline without fetching from BSE/SEBI.

Every message is clearly fake: the title starts with [SAMPLE DATA] and the
URL is on example.invalid. Each run uses a fresh run id, so the messages
are new to the dedup index and go all the way through to Postgres.

    python scripts/send_sample_news.py                    # 10 good messages
    python scripts/send_sample_news.py --count 1000       # more, for throughput runs
    python scripts/send_sample_news.py --duplicate        # also re-send the first one (exact duplicate)
    python scripts/send_sample_news.py --bad              # also send one message that isn't valid Avro
"""

from __future__ import annotations

import argparse
import random
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from confluent_kafka import Producer  # noqa: E402

from connectors.base import NewsRawProducer, content_hash  # noqa: E402

COMPANIES = [
    "Reliance Industries Limited",
    "Tata Consultancy Services Limited",
    "Infosys Limited",
    "HDFC Bank Limited",
    "ICICI Bank Limited",
    "State Bank of India",
    "Larsen & Toubro Limited",
    "Bajaj Finance Limited",
]
# Random filler words make each body different enough that SimHash doesn't
# treat two sample messages as near-duplicates of each other.
WORDS = (
    "board approved revenue margin quarter segment capital dividend audit director "
    "subsidiary order contract plant capacity export guidance filing exchange record "
    "meeting allotment debenture rating outlook acquisition merger scheme tribunal "
    "shareholder resolution interim final payout bonus split listing compliance"
).split()
TOPICS = ["board meeting intimation", "quarterly results", "dividend record date", "change in directors"]


def make_record(run_id: str, i: int, now_ms: int) -> dict:
    company = COMPANIES[i % len(COMPANIES)]
    topic = TOPICS[(i // len(COMPANIES)) % len(TOPICS)]
    url = f"https://example.invalid/sample/{run_id}/{i}"
    title = f"[SAMPLE DATA] {company} - {topic} ({run_id}-{i})"
    return {
        "source_id": f"SAMPLE-{run_id}-{i:06d}",
        "content_hash": content_hash(title, url),
        "source": "BSE",
        "url": url,
        "title": title,
        "body": f"Synthetic fixture about {company}: {topic}. Not a real announcement. "
        + " ".join(random.choices(WORDS, k=40)),
        "raw_object_uri": None,
        "etag": None,
        "published_ts": now_ms - i * 60_000,
        "ingested_ts": now_ms,
        "event_ts": None,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--duplicate", action="store_true", help="re-send the first message")
    parser.add_argument("--bad", action="store_true", help="send one message that is not valid Avro")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--schema-registry-url", default="http://localhost:8081")
    args = parser.parse_args()

    run_id = uuid.uuid4().hex[:8]
    now_ms = int(time.time() * 1000)
    producer = NewsRawProducer(args.bootstrap_servers, args.schema_registry_url)
    records = [make_record(run_id, i, now_ms) for i in range(args.count)]
    for record in records:
        producer.produce(record)
    if args.duplicate and records:
        producer.produce(records[0])
    sent = producer.flush()

    if args.bad:
        raw = Producer({"bootstrap.servers": args.bootstrap_servers})
        raw.produce("news.raw.v1", key=f"SAMPLE-{run_id}-BAD", value=b"this is not avro")
        raw.flush(10)
        sent += 1

    print(f"run {run_id}: sent {sent} message(s) to news.raw.v1")


if __name__ == "__main__":
    main()
