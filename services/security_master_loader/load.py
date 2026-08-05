"""Loads the security master into Neo4j.

Reads a CSV of companies (isin, symbol, name, aliases, sector, industry,
mcap_band) and MERGEs each row into a :Company node, keyed on isin only,
per docs/GRAPH_MODEL.md ("MERGE on unique keys only, never on full property
maps"). Existing nodes get their properties updated on match; new nodes get
created with all properties on first sight.

In the running system this same data is also published to the compacted
security.master.v1 Kafka topic, and Redis's ent:alias:* cache is invalidated
by a small worker consuming that topic on change (spec section 5.2). This
script only covers the Neo4j side, which is what Phase 1 (local skeleton)
calls for; the Kafka publish path lands with the streaming spine in Phase 4.

Usage:
    python load.py --csv seed_data/security_master_sample.csv
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
from dataclasses import dataclass

from neo4j import GraphDatabase

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("security_master_loader")

BATCH_SIZE = 500

MERGE_QUERY = """
UNWIND $rows AS row
MERGE (c:Company {isin: row.isin})
ON CREATE SET
    c.symbol = row.symbol,
    c.name = row.name,
    c.sector = row.sector,
    c.industry = row.industry,
    c.mcap_band = row.mcap_band,
    c.aliases = row.aliases,
    c.active = true
ON MATCH SET
    c.symbol = row.symbol,
    c.name = row.name,
    c.sector = row.sector,
    c.industry = row.industry,
    c.mcap_band = row.mcap_band,
    c.aliases = row.aliases
WITH c, row
FOREACH (_ IN CASE WHEN row.sector IS NOT NULL THEN [1] ELSE [] END |
    MERGE (s:Sector {name: row.sector})
    MERGE (c)-[:IN_SECTOR]->(s)
)
"""


@dataclass(frozen=True)
class SecurityRow:
    isin: str
    symbol: str
    name: str
    aliases: list[str]
    sector: str | None
    industry: str | None
    mcap_band: str | None

    def as_params(self) -> dict:
        return {
            "isin": self.isin,
            "symbol": self.symbol,
            "name": self.name,
            "aliases": self.aliases,
            "sector": self.sector or None,
            "industry": self.industry or None,
            "mcap_band": self.mcap_band or None,
        }


def read_rows(csv_path: str) -> list[SecurityRow]:
    rows: list[SecurityRow] = []
    with open(csv_path, newline="", encoding="utf-8") as f:
        for record in csv.DictReader(f):
            aliases = [a.strip() for a in record.get("aliases", "").split("|") if a.strip()]
            rows.append(
                SecurityRow(
                    isin=record["isin"].strip(),
                    symbol=record["symbol"].strip(),
                    name=record["name"].strip(),
                    aliases=aliases,
                    sector=record.get("sector", "").strip() or None,
                    industry=record.get("industry", "").strip() or None,
                    mcap_band=record.get("mcap_band", "").strip() or None,
                )
            )
    return rows


def _batches(rows: list[SecurityRow], size: int):
    for i in range(0, len(rows), size):
        yield rows[i : i + size]


def load(csv_path: str, uri: str, user: str, password: str, batch_size: int = BATCH_SIZE) -> int:
    rows = read_rows(csv_path)
    logger.info("read %d rows from %s", len(rows), csv_path)

    driver = GraphDatabase.driver(uri, auth=(user, password))
    written = 0
    try:
        with driver.session() as session:
            for batch in _batches(rows, batch_size):
                params = [r.as_params() for r in batch]
                session.execute_write(lambda tx, p=params: tx.run(MERGE_QUERY, rows=p))
                written += len(batch)
                logger.info("merged %d/%d companies", written, len(rows))
    finally:
        driver.close()

    return written


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", required=True, help="Path to the security master CSV.")
    parser.add_argument("--uri", default=os.environ.get("NEO4J_URI", "bolt://localhost:7687"))
    parser.add_argument("--user", default=os.environ.get("NEO4J_USER", "neo4j"))
    parser.add_argument("--password", default=os.environ.get("NEO4J_PASSWORD", "cascade_local_dev"))
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE)
    args = parser.parse_args()

    written = load(args.csv, args.uri, args.user, args.password, args.batch_size)
    logger.info("done: %d companies merged into Neo4j", written)


if __name__ == "__main__":
    main()
