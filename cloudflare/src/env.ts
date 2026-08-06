export interface RawIngestMessage {
  contentHash: string;
  source: "IR_RSS";
  url: string;
  title: string;
  body: string;
  publishedTs: number;
  ingestedTs: number;
}

export interface Env {
  AI: Ai;
  HYPERDRIVE: Hyperdrive;
  RAW_INGEST_QUEUE: Queue<RawIngestMessage>;

  /** Set in wrangler.jsonc `vars` -- not sensitive, just a feed URL. */
  IR_RSS_FEED_URL: string;

  /** Set via `wrangler secret put` (prod) / `.dev.vars` (local). See cloudflare/README.md. */
  UPSTASH_REDIS_REST_URL: string;
  UPSTASH_REDIS_REST_TOKEN: string;
  NEO4J_AURA_QUERY_API_URL: string;
  NEO4J_AURA_USER: string;
  NEO4J_AURA_PASSWORD: string;
}
