"""BSE notices connector. Real, permitted source (spec section 3): BSE's
official RSS feed, published for exactly this kind of consumption.

    python -m connectors.bse

Fetches https://www.bseindia.com/data/xml/notices.xml and produces one
Avro-encoded news.raw.v1 message per item through Schema Registry.
"""

import argparse
import logging
import time

from connectors.base import NewsRawProducer, build_news_raw_record, fetch_feed

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("connectors.bse")

FEED_URL = "https://www.bseindia.com/data/xml/notices.xml"
SOURCE = "BSE"


def run(
    feed_url: str = FEED_URL,
    bootstrap_servers: str = "localhost:9092",
    schema_registry_url: str = "http://localhost:8081",
) -> int:
    items = fetch_feed(feed_url)
    logger.info("fetched %d item(s) from %s", len(items), feed_url)

    producer = NewsRawProducer(bootstrap_servers=bootstrap_servers, schema_registry_url=schema_registry_url)
    ingested_ts = int(time.time() * 1000)

    for item in items:
        if not item.title or not item.link:
            continue
        record = build_news_raw_record(
            source_id=f"BSE-{item.link.rsplit('/', 1)[-1]}",
            source=SOURCE,
            item=item,
            ingested_ts_ms=ingested_ts,
        )
        producer.produce(record)

    produced = producer.flush()
    logger.info("produced %d record(s) to news.raw.v1", produced)
    return produced


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--feed-url", default=FEED_URL)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--schema-registry-url", default="http://localhost:8081")
    args = parser.parse_args()
    run(args.feed_url, args.bootstrap_servers, args.schema_registry_url)


if __name__ == "__main__":
    main()
