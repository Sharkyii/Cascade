"""Generic company IR RSS connector. Not runnable out of the box: needs a
real feed URL for one specific company (spec section 3, "company IR RSS
feeds"). Picking which company to track first is a decision for whoever
runs this, not something to guess at -- see docs/DATA_SOURCES.md.

    python -m connectors.ir_rss --feed-url https://example-company.com/ir/rss --source-id-prefix EXAMPLECO
"""

import argparse
import logging
import time

from connectors.base import NewsRawProducer, build_news_raw_record, fetch_feed

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("connectors.ir_rss")

SOURCE = "IR_RSS"


def run(
    feed_url: str,
    source_id_prefix: str,
    bootstrap_servers: str = "localhost:9092",
    schema_registry_url: str = "http://localhost:8081",
) -> int:
    items = fetch_feed(feed_url)
    logger.info("fetched %d item(s) from %s", len(items), feed_url)

    producer = NewsRawProducer(bootstrap_servers=bootstrap_servers, schema_registry_url=schema_registry_url)
    ingested_ts = int(time.time() * 1000)

    for i, item in enumerate(items):
        if not item.title or not item.link:
            continue
        record = build_news_raw_record(
            source_id=f"{source_id_prefix}-{i}-{item.link.rsplit('/', 1)[-1][:32]}",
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
    parser.add_argument("--feed-url", required=True, help="A real company IR RSS feed URL.")
    parser.add_argument("--source-id-prefix", required=True, help="e.g. the company's NSE/BSE symbol.")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--schema-registry-url", default="http://localhost:8081")
    args = parser.parse_args()
    run(args.feed_url, args.source_id_prefix, args.bootstrap_servers, args.schema_registry_url)


if __name__ == "__main__":
    main()
