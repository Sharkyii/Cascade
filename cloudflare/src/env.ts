export type RawSource = "BSE" | "SEBI" | "IR_RSS";

export interface RawIngestMessage {
  contentHash: string;
  source: RawSource;
  url: string;
  title: string;
  body: string;
  publishedTs: number;
  ingestedTs: number;
}

export interface Env {
  AI: Ai;
  /** Undefined until `wrangler hyperdrive create` has run against a real
   * Neon connection string and the binding is added back to
   * wrangler.jsonc -- see cloudflare/README.md. Optional on purpose:
   * Hyperdrive's ID is validated as a real resource at deploy time, so a
   * placeholder here would block deployment entirely rather than just
   * this one binding being unavailable. */
  HYPERDRIVE?: Hyperdrive;
  RAW_INGEST_QUEUE: Queue<RawIngestMessage>;

  /** Set in wrangler.jsonc `vars` -- not sensitive, just a feed URL. Despite
   * the binding name, this can point at any permitted RSS source (BSE,
   * SEBI, or an actual company IR feed); RSS_SOURCE_TAG says which. */
  IR_RSS_FEED_URL: string;
  RSS_SOURCE_TAG: RawSource;

  /** Set via `wrangler secret put` (prod) / `.dev.vars` (local). See
   * cloudflare/README.md. Optional for the same reason as HYPERDRIVE:
   * unset secrets are just undefined at runtime, not a deploy blocker,
   * so the type reflects that they may genuinely be missing. */
  UPSTASH_REDIS_REST_URL?: string;
  UPSTASH_REDIS_REST_TOKEN?: string;
  NEO4J_AURA_QUERY_API_URL?: string;
  NEO4J_AURA_USER?: string;
  NEO4J_AURA_PASSWORD?: string;
}
