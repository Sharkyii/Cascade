/**
 * Minimal client for Neo4j Aura's Query API (Cypher over HTTPS).
 *
 * Workers can't speak raw Bolt/TCP, so this is how this project talks to
 * the graph at request time. Offline admin/seed work (loading the security
 * master) still goes over Bolt, using the standard `neo4j` Python driver
 * in services/security_master_loader/load.py -- that script runs on a
 * normal machine, not inside the Workers runtime, so Bolt is fine there.
 * See docs/DEPLOYMENT.md for the full reasoning.
 *
 * Request/response shape confirmed against Neo4j's Query API docs:
 * POST {queryApiUrl}, Basic auth, `{"statement": ..., "parameters": ...}`,
 * response `{"data": {"fields": [...], "values": [[...], ...]}}`. Neo4j
 * wraps typed values in the response (e.g. `{"$type": "String", "_value":
 * "..."}`) to preserve Cypher types in JSON; `unwrapValue` below handles
 * that. This hasn't been exercised against a live Aura instance yet since
 * the account didn't exist while this was written -- verify the wrapper
 * shape against a real response during setup (cloudflare/README.md) and
 * adjust `unwrapValue` if Aura's actual envelope differs.
 */

export interface Neo4jHttpConfig {
  /** e.g. https://<instance-id>.databases.neo4j.io/db/neo4j/query/v2 */
  queryApiUrl: string;
  username: string;
  password: string;
}

export interface Neo4jQueryResult {
  fields: string[];
  rows: unknown[][];
}

function unwrapValue(value: unknown): unknown {
  if (
    value !== null &&
    typeof value === "object" &&
    "$type" in (value as Record<string, unknown>) &&
    "_value" in (value as Record<string, unknown>)
  ) {
    return (value as { _value: unknown })._value;
  }
  return value;
}

export async function runCypher(
  config: Neo4jHttpConfig,
  statement: string,
  parameters: Record<string, unknown> = {},
): Promise<Neo4jQueryResult> {
  const response = await fetch(config.queryApiUrl, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Accept: "application/json",
      Authorization: `Basic ${btoa(`${config.username}:${config.password}`)}`,
    },
    body: JSON.stringify({ statement, parameters }),
  });

  if (!response.ok) {
    const body = await response.text();
    throw new Error(`Neo4j Query API request failed: ${response.status} ${body}`);
  }

  const json = (await response.json()) as { data: { fields: string[]; values: unknown[][] } };
  return {
    fields: json.data.fields,
    rows: json.data.values.map((row) => row.map(unwrapValue)),
  };
}

/**
 * graph_fulltext_lookup for resolver.ts's chain: best single match on the
 * `company_names` fulltext index (see neo4j/init/001_constraints.cypher).
 */
export function makeGraphFulltextLookup(config: Neo4jHttpConfig) {
  return async (normalizedName: string): Promise<string | null> => {
    const result = await runCypher(
      config,
      `CALL db.index.fulltext.queryNodes('company_names', $query) YIELD node, score
       RETURN node.isin AS isin
       ORDER BY score DESC LIMIT 1`,
      { query: normalizedName },
    );
    const row = result.rows[0];
    if (!row) return null;
    const isinIdx = result.fields.indexOf("isin");
    return (row[isinIdx] as string) ?? null;
  };
}

/**
 * Simplified "mention detection": does any known company name or alias
 * appear as a substring of this text? Real NER/extraction is the S3 LLM's
 * job in the full cascade (out of scope for this first vertical slice);
 * this stands in for it by checking against what's already seeded in the
 * graph (services/security_master_loader). Returns the matched name, which
 * then goes through resolve()'s normal cache -> graph -> fuzzy chain --
 * this only answers "what should I try to resolve," not "what's its ISIN."
 */
export function makeMentionLookup(config: Neo4jHttpConfig) {
  return async (text: string): Promise<string | null> => {
    const result = await runCypher(
      config,
      `MATCH (c:Company)
       WHERE any(alias IN c.aliases + [c.name] WHERE toLower($text) CONTAINS toLower(alias))
       RETURN c.name AS name
       LIMIT 1`,
      { text },
    );
    const row = result.rows[0];
    if (!row) return null;
    const nameIdx = result.fields.indexOf("name");
    return (row[nameIdx] as string) ?? null;
  };
}

/**
 * fuzzy_candidates_lookup for resolver.ts's chain: widen the same fulltext
 * query to several candidates for local Levenshtein re-scoring.
 */
export function makeFuzzyCandidatesLookup(config: Neo4jHttpConfig) {
  return async (normalizedName: string): Promise<Array<[name: string, isin: string]>> => {
    const result = await runCypher(
      config,
      `CALL db.index.fulltext.queryNodes('company_names', $query) YIELD node, score
       RETURN node.name AS name, node.isin AS isin
       ORDER BY score DESC LIMIT 5`,
      { query: normalizedName },
    );
    const nameIdx = result.fields.indexOf("name");
    const isinIdx = result.fields.indexOf("isin");
    return result.rows.map((row) => [row[nameIdx] as string, row[isinIdx] as string]);
  };
}
