# Security master loader

Loads company records into Neo4j as `:Company` nodes, `MERGE`d on `isin`
only, in batches of 500 (see `load.py` for why never merging on a full
property map matters here).

```bash
python load.py --csv seed_data/security_master_sample.csv
```

`seed_data/security_master_sample.csv` is ten well-known NSE large-cap
names for local development and for exercising entity resolution tests
end to end. It is illustrative seed data, not a verified security master.
Before this loader is pointed at anything beyond local dev, the ISINs and
metadata need to come from an authoritative source (NSE/BSE listed company
master) rather than this file, and that source needs to be documented in
`docs/DATA_SOURCES.md`.
