/**
 * Upstash Redis client, scoped to the `dd:*` (dedup band index) and
 * `ent:*` (entity alias cache) prefixes described in docs/ARCHITECTURE.md
 * section 5. Upstash's REST client works natively in Workers (fetch-based,
 * no raw TCP), which is why it's the Redis replacement in this project;
 * see docs/DEPLOYMENT.md for the full substitution reasoning.
 *
 * Only the two prefixes this project's first vertical slice needs are
 * implemented. Rate limiting (`rl:*`/`fetch:*`), the inference cache
 * (`inf:*`), and the review queue (`rq:*`) are follow-on work.
 */

import { Redis } from "@upstash/redis";

export interface RedisConfig {
  url: string;
  token: string;
}

export function createRedisClient(config: RedisConfig): Redis {
  return new Redis({ url: config.url, token: config.token });
}

const DEDUP_TTL_SECONDS = 60 * 60 * 24 * 30; // 30 days
const ALIAS_TTL_SECONDS = 60 * 60 * 24; // 24 hours

/** dd:band:{i}:{value} -> Set of content_hash. */
export async function addToDedupBand(
  redis: Redis,
  bandIndex: number,
  bandValue: bigint,
  contentHash: string,
): Promise<void> {
  const key = `dd:band:${bandIndex}:${bandValue.toString()}`;
  await redis.sadd(key, contentHash);
  await redis.expire(key, DEDUP_TTL_SECONDS);
}

export async function getDedupBandCandidates(
  redis: Redis,
  bandIndex: number,
  bandValue: bigint,
): Promise<string[]> {
  const key = `dd:band:${bandIndex}:${bandValue.toString()}`;
  return (await redis.smembers(key)) as string[];
}

/** dd:seen:{content_hash} -- exact-hash pre-check, cheaper than the band lookup. */
export async function markSeenIfNew(redis: Redis, contentHash: string): Promise<boolean> {
  const key = `dd:seen:${contentHash}`;
  const wasSet = await redis.set(key, "1", { nx: true, ex: DEDUP_TTL_SECONDS });
  return wasSet === "OK";
}

/** ent:alias:{normalized_name} -> isin, read-through cache over Neo4j. */
export async function getAliasIsin(redis: Redis, normalizedName: string): Promise<string | null> {
  const value = await redis.get<string>(`ent:alias:${normalizedName}`);
  return value ?? null;
}

export async function setAliasIsin(redis: Redis, normalizedName: string, isin: string): Promise<void> {
  await redis.set(`ent:alias:${normalizedName}`, isin, { ex: ALIAS_TTL_SECONDS });
}
