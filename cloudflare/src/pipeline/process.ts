/**
 * Queue consumer for `cascade-raw-ingest`: dedup -> entity resolution ->
 * sentiment -> upsert into Neon. This is the first vertical slice per
 * docs/DEPLOYMENT.md -- S2/S3 LLM verification and extraction, impact
 * propagation, and the review queue are explicitly not built here.
 */

import { Client } from "pg";
import type { Env, RawIngestMessage } from "../env";
import { bandValues, hammingDistance, simhash } from "../dedup/simhash";
import { resolve, type ResolutionResult } from "../entity-resolution/resolver";
import {
  makeFuzzyCandidatesLookup,
  makeGraphFulltextLookup,
  makeMentionLookup,
  type Neo4jHttpConfig,
} from "../lib/neo4j-http";
import {
  addToDedupBand,
  createRedisClient,
  getAliasIsin,
  getDedupBandCandidates,
  markSeenIfNew,
  setAliasIsin,
} from "../lib/redis";

const SIMHASH_THRESHOLD = 3;
const NUM_BANDS = 4;
const DEDUP_FP_TTL_SECONDS = 60 * 60 * 24 * 30;
const SENTIMENT_MODEL = "@cf/huggingface/distilbert-sst-2-int8";

interface SentimentResult {
  label: string | null;
  score: number | null;
  modelVersion: string;
}

/**
 * SST-2 is binary (positive/negative, movie-review vocabulary trained) --
 * a real fidelity gap against FinBERT's 3-way finance-tuned classification
 * in the spec. Flagged in docs/DEPLOYMENT.md, not hidden here.
 *
 * Response shape is per Cloudflare's documented examples (array of
 * {label, score}); not yet confirmed against a live call for this
 * project since deployment credentials didn't exist while this was
 * written. Verify once deployed and adjust the parsing below if it
 * differs.
 */
async function classifySentiment(env: Env, text: string): Promise<SentimentResult> {
  try {
    const result = await env.AI.run(SENTIMENT_MODEL, { text: text.slice(0, 4000) });
    const predictions = Array.isArray(result) ? result : (result as { label?: string; score?: number }[]);
    const top = predictions?.[0];
    return {
      label: top?.label ?? null,
      score: typeof top?.score === "number" ? top.score : null,
      modelVersion: SENTIMENT_MODEL,
    };
  } catch (error) {
    console.error("sentiment classification failed", error);
    return { label: null, score: null, modelVersion: SENTIMENT_MODEL };
  }
}

async function upsertEvent(
  env: Env,
  msg: RawIngestMessage,
  entity: ResolutionResult,
  sentiment: SentimentResult,
): Promise<void> {
  if (!env.HYPERDRIVE) {
    throw new Error(
      "HYPERDRIVE binding not configured yet -- see cloudflare/README.md. " +
        "Dedup and entity resolution still ran; only the Postgres write was skipped.",
    );
  }
  const client = new Client({ connectionString: env.HYPERDRIVE.connectionString });
  await client.connect();
  try {
    await client.query(
      `INSERT INTO cascade.sentiment_pipeline_run
         (content_hash, source, url, title, resolved_isin, entity_confidence,
          entity_resolution_method, sentiment_label, sentiment_score, model_version,
          published_ts, ingested_ts)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, to_timestamp($11 / 1000.0), to_timestamp($12 / 1000.0))
       ON CONFLICT (content_hash) DO NOTHING`,
      [
        msg.contentHash,
        msg.source,
        msg.url,
        msg.title,
        entity.isin,
        entity.confidence,
        entity.method,
        sentiment.label,
        sentiment.score,
        sentiment.modelVersion,
        msg.publishedTs,
        msg.ingestedTs,
      ],
    );
  } finally {
    await client.end();
  }
}

export async function processMessage(msg: RawIngestMessage, env: Env): Promise<void> {
  if (
    !env.UPSTASH_REDIS_REST_URL ||
    !env.UPSTASH_REDIS_REST_TOKEN ||
    !env.NEO4J_AURA_QUERY_API_URL ||
    !env.NEO4J_AURA_USER ||
    !env.NEO4J_AURA_PASSWORD
  ) {
    throw new Error(
      "Upstash/Neo4j Aura secrets not configured yet -- see cloudflare/README.md. " +
        "The connector is live and queueing messages; processing is paused until these are set.",
    );
  }

  const redis = createRedisClient({
    url: env.UPSTASH_REDIS_REST_URL,
    token: env.UPSTASH_REDIS_REST_TOKEN,
  });
  const neo4jConfig: Neo4jHttpConfig = {
    queryApiUrl: env.NEO4J_AURA_QUERY_API_URL,
    username: env.NEO4J_AURA_USER,
    password: env.NEO4J_AURA_PASSWORD,
  };

  // 1. Exact-hash dedup pre-check.
  const isNew = await markSeenIfNew(redis, msg.contentHash);
  if (!isNew) {
    console.log(`duplicate (exact hash): ${msg.contentHash}`);
    return;
  }

  // 2. SimHash near-duplicate check against existing band members. This
  // slice stops at "is it a duplicate" -- full cluster formation
  // (cluster_id, merged source_urls) is follow-on work.
  const text = `${msg.title}\n${msg.body}`;
  const fingerprint = simhash(text);
  const bands = bandValues(fingerprint, NUM_BANDS);

  for (let i = 0; i < bands.length; i++) {
    const candidates = await getDedupBandCandidates(redis, i, bands[i]!);
    for (const candidateHash of candidates) {
      if (candidateHash === msg.contentHash) continue;
      const candidateFpRaw = await redis.get<string>(`dd:fp:${candidateHash}`);
      if (candidateFpRaw === null || candidateFpRaw === undefined) continue;
      if (hammingDistance(fingerprint, BigInt(candidateFpRaw)) <= SIMHASH_THRESHOLD) {
        console.log(`duplicate (near, simhash): ${msg.contentHash} ~ ${candidateHash}`);
        return;
      }
    }
  }

  await redis.set(`dd:fp:${msg.contentHash}`, fingerprint.toString(), { ex: DEDUP_FP_TTL_SECONDS });
  for (let i = 0; i < bands.length; i++) {
    await addToDedupBand(redis, i, bands[i]!, msg.contentHash);
  }

  // 3. Entity resolution: find a candidate mention, then run it through the
  // full cache -> graph fulltext -> fuzzy chain.
  const mention = await makeMentionLookup(neo4jConfig)(text);
  let entityResult: ResolutionResult = { isin: null, confidence: 0, method: "unresolved" };
  if (mention) {
    entityResult = await resolve(
      mention,
      (normalized) => getAliasIsin(redis, normalized),
      makeGraphFulltextLookup(neo4jConfig),
      makeFuzzyCandidatesLookup(neo4jConfig),
    );
    if (entityResult.isin && entityResult.method !== "cache") {
      await setAliasIsin(redis, mention.toLowerCase(), entityResult.isin);
    }
  }

  // 4. Sentiment.
  const sentiment = await classifySentiment(env, text);

  // 5. Land the row. Neon plays the role news.events.v1 plays in the spec
  // for this slice -- see docs/DEPLOYMENT.md.
  await upsertEvent(env, msg, entityResult, sentiment);
}
