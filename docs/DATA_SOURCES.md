# Data sources

Cascade only ingests from sources whose terms of service permit it. This
document lists every source considered, its licensing basis, and the
reasoning for including or excluding it. An ambiguous source is excluded
by default; the decision to skip it is logged here rather than left
implicit.

## Included

| Source | What we take | Basis |
|---|---|---|
| BSE corporate announcements | Company disclosures filed with the exchange | Public regulatory disclosure, published by the exchange for market consumption |
| NSE corporate announcements | Company disclosures filed with the exchange | Public regulatory disclosure, published by the exchange for market consumption |
| SEBI public disclosures | Regulatory orders, circulars, public notices | Public regulator publication |
| Company IR RSS feeds | Press releases, investor announcements | Published by the company itself, via a feed intended for syndication |
| RSS feeds published for consumption | Any feed a publisher explicitly serves for syndication | Feed is offered for exactly this purpose; no scraping involved |

Fetching from any of these still goes through the connector's rate limiter
(`rl:*` in Redis, per spec section 5.4) and respects `robots.txt` and
per-source terms even where the source is on this list, since an announced
feed can still restrict request rate or automated re-publication of full
text.

## Excluded

| Source considered | Why it's excluded |
|---|---|
| HTML scraping of any site whose `robots.txt` or terms of service disallow automated access | Explicit prohibition in the spec's non-negotiable constraints. Not revisited case by case. |
| General financial news sites without a syndication feed or an explicit API | Ambiguous ToS on automated collection and republication of full article text. Default is to skip rather than interpret terms favorably. |
| Social media (X/Twitter, Telegram channels, WhatsApp forwards) | Provenance and authenticity are unverifiable at ingestion time, and most platforms' terms restrict automated collection for this kind of downstream use regardless. |
| Broker research notes / third-party analyst reports | These already contain interpretation and, in many cases, recommendations. Out of scope both on licensing grounds and because the system's output must never read as investment advice; ingesting advisory content raises the risk of that leaking into extraction. |

## Handling an ambiguous source

If a new source looks useful and its terms are not clearly permissive:

1. Do not fetch it.
2. Add a row to the table above under "Excluded" with the specific reason.
3. If it seems worth revisiting (for example, the source later publishes an
   official feed or API), note that as a follow-up rather than fetching in
   the meantime.

## Open item

This list has not yet been exercised against real connector code (that's
Phase 4, the streaming spine). Once connectors exist, this document should
be updated with the actual feed URLs or API endpoints in use per source,
and any per-source rate limits observed in practice.
