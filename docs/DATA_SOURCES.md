# Data sources

Cascade only ingests from sources whose terms of service permit it. This
document lists every source considered, its licensing basis, and the
reasoning for including or excluding it. An ambiguous source is excluded
by default; the decision to skip it is logged here rather than left
implicit.

## Included: fact pipeline (`connectors/`)

These feed `news.raw.v1` and flow through dedup, entity resolution, and
eventually event extraction -- the pipeline that produces confidence-scored
facts.

| Source | Feed | Status |
|---|---|---|
| BSE corporate announcements/notices | `https://www.bseindia.com/data/xml/notices.xml` -- official RSS | Built and verified: `connectors/bse.py`. Confirmed live against the real feed. |
| SEBI public disclosures | `https://www.sebi.gov.in/sebirss.xml` -- official RSS | Built and verified: `connectors/sebi.py`. Confirmed live against the real feed. |
| Company IR RSS feeds | Whatever feed a company publishes for syndication | Connector built (`connectors/ir_rss.py`) and generic; not runnable until a real feed URL for a specific company is chosen. Picking that company is a decision for whoever runs this, not something to guess at. |
| RSS feeds published for consumption | Any feed a publisher explicitly serves for syndication | Same connector pattern as the above three; add as needed. |

**NSE corporate announcements: excluded.** Checked directly while building
the connectors: NSE does not publish a public developer API or an
official RSS feed for corporate announcements. Only unofficial
scrapers/third-party aggregators exist. Per this document's own policy
below, an ambiguous or unofficial-only source gets skipped, not scraped.
Revisit if NSE ever publishes something official.

Fetching from any of these still goes through the connector's rate limiter
(`rl:*` in Redis, per spec section 5.4 -- not yet built, these connectors
currently fetch once per invocation rather than on a schedule) and
respects `robots.txt` and per-source terms even where the source is on
this list.

## Included: unverified social signal lane (`connectors/social/`)

A second, deliberately separate lane, added because provenance from these
sources genuinely can't be verified the way a regulatory filing can. This
content never becomes a confidence-scored fact: it lands in `social.raw.v1`
(not `news.raw.v1`), and nothing in `services/streaming/dedup_consumer.py`
or `entity_resolution_consumer.py` reads from it. See
`schemas/avro/social_raw_v1.avsc` and `docs/ARCHITECTURE.md`.

| Source | Status |
|---|---|
| Reddit (`r/IndianStreetBets`, `r/StockMarketIndia`, `r/IndiaInvestments`) | Connector built (`connectors/social/reddit.py`), real PRAW-based code, verified to import cleanly and the Avro/Schema-Registry path is proven working. **Not actually runnable yet**: Reddit closed self-service API registration in 2026 -- new apps need manual review (2-4 weeks, not guaranteed). Needs `REDDIT_CLIENT_ID`/`REDDIT_CLIENT_SECRET` from an approved app. |

**X/Twitter: not built, and not recommended right now.** Checked directly:
as of February 2026, X has no free tier at all -- pay-per-use only ($0.015
per post created, $0.005 per post read), no way around it. This conflicts
directly with the no-card/no-cost constraint held throughout this
project's build so far. If that trade-off becomes acceptable later,
building the connector is straightforward (same pattern as Reddit's, into
the same social lane) -- but it shouldn't happen without deliberately
deciding to pay for it.

## Excluded

| Source considered | Why it's excluded |
|---|---|
| HTML scraping of any site whose `robots.txt` or terms of service disallow automated access | Explicit prohibition in the spec's non-negotiable constraints. Not revisited case by case. |
| General financial news sites without a syndication feed or an explicit API | Ambiguous ToS on automated collection and republication of full article text. Default is to skip rather than interpret terms favorably. |
| NSE corporate announcements | No official public API or RSS feed exists; only unofficial scrapers. See above. |
| X/Twitter | No free tier as of Feb 2026; cost conflicts with this project's constraints. See above -- revisit only as a deliberate paid decision. |
| Telegram channels, WhatsApp forwards | Same reasoning as Reddit's provenance problem, but without even Reddit's official API to build against cleanly. Not pursued. |
| Broker research notes / third-party analyst reports | These already contain interpretation and, in many cases, recommendations. Out of scope both on licensing grounds and because the system's output must never read as investment advice; ingesting advisory content raises the risk of that leaking into extraction. |

## Handling an ambiguous source

If a new source looks useful and its terms are not clearly permissive:

1. Do not fetch it.
2. Add a row to the table above under "Excluded" with the specific reason.
3. If it seems worth revisiting (for example, the source later publishes an
   official feed or API), note that as a follow-up rather than fetching in
   the meantime.

## Why social content gets its own lane instead of being excluded outright

Reddit and financial-Twitter-style content were originally going to be
excluded entirely, matching the same reasoning as Telegram/WhatsApp above.
The call was made to build it instead, but genuinely separately: a
different topic (`social.raw.v1`), a different schema (no `primary_isin`,
no confidence field -- see `schemas/avro/social_raw_v1.avsc`'s doc
comment), and no path into `news.deduped.v1`/`news.resolved.v1`/
`news.events.v1`. `mentioned_tickers` on a social record is routing
metadata from naive substring matching, not an entity resolution result,
and is never treated as one. If this boundary ever gets blurred (social
content flowing into the fact pipeline, even partially), that's a
regression against a deliberate decision, not a refactor.
