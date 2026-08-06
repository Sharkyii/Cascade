/**
 * First connector: one company IR RSS feed, on the Cron Trigger configured
 * in wrangler.jsonc. Fetches, computes content_hash, pushes onto the
 * raw-ingest queue. No object storage archival yet (R2 needs a one-time
 * dashboard enable that hasn't happened -- see docs/DEPLOYMENT.md).
 *
 * RSS parsing is a targeted regex extractor, not a general XML parser.
 * Good enough for well-formed feeds; swap in a real parser (e.g.
 * fast-xml-parser) if a feed doesn't fit this shape (unescaped entities,
 * unusual namespaces).
 */

import type { RawIngestMessage, RawSource } from "../env";

export interface FeedItem {
  title: string;
  link: string;
  pubDate: string | null;
  description: string;
}

export function parseRssItems(xml: string): FeedItem[] {
  const items: FeedItem[] = [];
  const itemRe = /<item\b[^>]*>([\s\S]*?)<\/item>/gi;
  let match: RegExpExecArray | null;
  while ((match = itemRe.exec(xml)) !== null) {
    const block = match[1]!;
    items.push({
      title: extractField(block, "title") ?? "",
      link: extractField(block, "link") ?? "",
      pubDate: extractField(block, "pubDate"),
      description: extractField(block, "description") ?? "",
    });
  }
  return items;
}

function extractField(block: string, tag: string): string | null {
  const re = new RegExp(`<${tag}\\b[^>]*>([\\s\\S]*?)<\\/${tag}>`, "i");
  const match = re.exec(block);
  if (!match) return null;
  const raw = match[1]!.trim();
  const cdata = /^<!\[CDATA\[([\s\S]*)\]\]>$/.exec(raw);
  return (cdata ? cdata[1]! : raw).trim();
}

export async function contentHash(input: string): Promise<string> {
  const bytes = new TextEncoder().encode(input);
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  return [...new Uint8Array(digest)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

export interface IrRssEnv {
  IR_RSS_FEED_URL: string;
  RSS_SOURCE_TAG: RawSource;
  RAW_INGEST_QUEUE: Queue<RawIngestMessage>;
}

export async function fetchAndEnqueue(env: IrRssEnv): Promise<{ fetched: number; enqueued: number }> {
  const response = await fetch(env.IR_RSS_FEED_URL);
  if (!response.ok) {
    throw new Error(`failed to fetch ${env.IR_RSS_FEED_URL}: ${response.status}`);
  }
  const xml = await response.text();
  const items = parseRssItems(xml);
  const ingestedTs = Date.now();

  let enqueued = 0;
  for (const item of items) {
    if (!item.title || !item.link) continue;

    const hash = await contentHash(`${item.title}\n${item.link}`);
    const parsedPublishedTs = item.pubDate ? Date.parse(item.pubDate) : NaN;
    const publishedTs = Number.isNaN(parsedPublishedTs) ? ingestedTs : parsedPublishedTs;

    const message: RawIngestMessage = {
      contentHash: hash,
      source: env.RSS_SOURCE_TAG,
      url: item.link,
      title: item.title,
      body: item.description,
      publishedTs,
      ingestedTs,
    };
    await env.RAW_INGEST_QUEUE.send(message, { contentType: "json" });
    enqueued += 1;
  }

  return { fetched: items.length, enqueued };
}
