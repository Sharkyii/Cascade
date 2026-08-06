"""Reddit connector -- the "unverified social signal" lane, deliberately
separate from the news.* pipeline (docs/DATA_SOURCES.md).

Produces to social.raw.v1, never to news.raw.v1. Nothing downstream of
this topic feeds into news.deduped.v1/news.resolved.v1/news.events.v1;
see services/streaming/dedup_consumer.py and entity_resolution_consumer.py,
neither of which reads from social.raw.v1.

NOT RUNNABLE without your own approved Reddit API app: self-service
registration is closed as of 2026, new apps need manual review (2-4
weeks, not guaranteed). Register at reddit.com/prefs/apps, then set:
    REDDIT_CLIENT_ID, REDDIT_CLIENT_SECRET, REDDIT_USER_AGENT

Only reads a small, explicit list of financial subreddits -- not a
firehose -- and does simple ticker/name matching against the security
master already in Neo4j to tag relevance. That tagging
(`mentioned_tickers`) is not entity resolution: it's routing metadata,
carries no confidence score, and is never treated as a resolved primary_isin.

    python -m connectors.social.reddit
"""

import argparse
import logging
import os
import time

import praw

from connectors.base import NewsRawProducer, content_hash
from services.streaming.neo4j_entity_lookup import driver_from_env

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("connectors.social.reddit")

DEFAULT_SUBREDDITS = ["IndianStreetBets", "StockMarketIndia", "IndiaInvestments"]
POST_LIMIT_PER_SUBREDDIT = 25


def _known_company_names(driver) -> list[str]:
    with driver.session() as session:
        records = session.run("MATCH (c:Company) RETURN c.name AS name, c.aliases AS aliases")
        names = []
        for r in records:
            names.append(r["name"])
            names.extend(r["aliases"] or [])
    return names


def _match_tickers(text: str, known_names: list[str]) -> list[str]:
    lowered = text.lower()
    return sorted({name for name in known_names if name.lower() in lowered})


def _build_social_producer(
    bootstrap_servers: str,
    schema_registry_url: str,
) -> NewsRawProducer:
    # Reuses NewsRawProducer's Avro/Schema-Registry plumbing against a
    # different schema and topic -- see connectors/base.py.
    from pathlib import Path

    schema_path = str(Path(__file__).resolve().parent.parent.parent / "schemas" / "avro" / "social_raw_v1.avsc")
    return NewsRawProducer(
        bootstrap_servers=bootstrap_servers,
        schema_registry_url=schema_registry_url,
        schema_path=schema_path,
        topic="social.raw.v1",
    )


def run(
    subreddits: list[str] = DEFAULT_SUBREDDITS,
    bootstrap_servers: str = "localhost:9092",
    schema_registry_url: str = "http://localhost:8081",
) -> int:
    reddit = praw.Reddit(
        client_id=os.environ["REDDIT_CLIENT_ID"],
        client_secret=os.environ["REDDIT_CLIENT_SECRET"],
        user_agent=os.environ.get("REDDIT_USER_AGENT", "cascade-connector/0.1"),
    )

    neo4j_driver = driver_from_env()
    known_names = _known_company_names(neo4j_driver)

    producer = _build_social_producer(bootstrap_servers, schema_registry_url)
    ingested_ts = int(time.time() * 1000)

    for subreddit_name in subreddits:
        subreddit = reddit.subreddit(subreddit_name)
        for post in subreddit.new(limit=POST_LIMIT_PER_SUBREDDIT):
            body = getattr(post, "selftext", "") or ""
            record = {
                "platform": "reddit",
                "post_id": post.id,
                "content_hash": content_hash(post.title, post.url),
                "community": subreddit_name,
                "author": str(post.author) if post.author else None,
                "title": post.title,
                "body": body,
                "url": f"https://reddit.com{post.permalink}",
                "mentioned_tickers": _match_tickers(f"{post.title}\n{body}", known_names),
                "published_ts": int(post.created_utc * 1000),
                "ingested_ts": ingested_ts,
            }
            producer.produce(record, key=record["post_id"])

    produced = producer.flush()
    logger.info("produced %d record(s) to social.raw.v1", produced)
    return produced


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--subreddits", nargs="+", default=DEFAULT_SUBREDDITS)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--schema-registry-url", default="http://localhost:8081")
    args = parser.parse_args()
    run(args.subreddits, args.bootstrap_servers, args.schema_registry_url)


if __name__ == "__main__":
    main()
