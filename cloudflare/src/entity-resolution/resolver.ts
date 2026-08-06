/**
 * Entity resolution: turning a mention of a company name into an ISIN.
 *
 * TypeScript port of services/entity_resolution/resolver.py (see
 * docs/DEPLOYMENT.md for why this project exists). The resolution chain is
 * the same -- cache -> graph fulltext -> fuzzy match -> unresolved -- with
 * two deliberate differences from the Python version:
 *
 * 1. The lookups are async here. The Python version kept them sync because
 *    its only job was to prove the chain logic in isolation with fake
 *    lookups; in this Worker the real lookups are HTTP calls (Upstash
 *    Redis, Neo4j Aura's Query API), so async is the honest shape.
 * 2. Fuzzy scoring uses normalized Levenshtein distance instead of
 *    Python's difflib (Ratcliff/Obershelp). Different algorithm, same
 *    0-1 similarity contract; picked to avoid pulling in a dependency for
 *    something this small. Verified against the same threshold cases the
 *    Python test suite covers.
 */

const WHITESPACE_RE = /\s+/g;
const SUFFIX_RE = /\b(ltd|limited|pvt|private|inc|incorporated|corp|corporation|plc|llp|co)\b\.?/gi;
const PUNCTUATION_RE = /[^\w\s&]/g;

/**
 * Lowercase, drop common corporate suffixes, collapse whitespace.
 * "Reliance Industries Ltd." and "reliance industries" need to normalize
 * to the same string, or the alias cache never hits.
 */
export function normalizeName(name: string): string {
  let normalized = name.toLowerCase();
  normalized = normalized.replace(SUFFIX_RE, "");
  normalized = normalized.replace(PUNCTUATION_RE, " ");
  return normalized.replace(WHITESPACE_RE, " ").trim();
}

function levenshtein(a: string, b: string): number {
  const m = a.length;
  const n = b.length;
  if (m === 0) return n;
  if (n === 0) return m;

  const row = new Array<number>(n + 1);
  for (let j = 0; j <= n; j++) row[j] = j;

  for (let i = 1; i <= m; i++) {
    let prev = row[0]!;
    row[0] = i;
    for (let j = 1; j <= n; j++) {
      const temp = row[j]!;
      row[j] = a[i - 1] === b[j - 1] ? prev : 1 + Math.min(prev, row[j]!, row[j - 1]!);
      prev = temp;
    }
  }
  return row[n]!;
}

export function fuzzyScore(a: string, b: string): number {
  const na = normalizeName(a);
  const nb = normalizeName(b);
  if (na === nb) return 1.0;
  const maxLen = Math.max(na.length, nb.length);
  if (maxLen === 0) return 1.0;
  return 1 - levenshtein(na, nb) / maxLen;
}

export type ResolutionMethod = "cache" | "graph_fulltext" | "fuzzy_match" | "unresolved";

export interface ResolutionResult {
  isin: string | null;
  confidence: number;
  method: ResolutionMethod;
}

export type CandidateLookup = (normalized: string) => Promise<string | null>;
export type FuzzyCandidatesLookup = (normalized: string) => Promise<Array<[name: string, isin: string]>>;

/**
 * Resolve a raw entity mention to an ISIN.
 *
 * `cacheLookup` and `graphFulltextLookup` each take a normalized name and
 * return an ISIN or null. `fuzzyCandidatesLookup` takes a normalized name
 * and returns [name, isin] pairs to score against -- in production this is
 * a Neo4j Aura fulltext query widened to return several near matches.
 *
 * `confidence` on the result is entity_confidence, reported separately
 * from event confidence per spec section 8.2. Unresolved entities must
 * never auto-publish; that gate is enforced by the caller, where events
 * are written, not here.
 */
export async function resolve(
  rawName: string,
  cacheLookup: CandidateLookup,
  graphFulltextLookup: CandidateLookup,
  fuzzyCandidatesLookup: FuzzyCandidatesLookup,
  fuzzyThreshold = 0.85,
): Promise<ResolutionResult> {
  const normalized = normalizeName(rawName);
  if (!normalized) {
    return { isin: null, confidence: 0, method: "unresolved" };
  }

  const cached = await cacheLookup(normalized);
  if (cached !== null) {
    return { isin: cached, confidence: 1.0, method: "cache" };
  }

  const graphHit = await graphFulltextLookup(normalized);
  if (graphHit !== null) {
    return { isin: graphHit, confidence: 0.95, method: "graph_fulltext" };
  }

  let bestIsin: string | null = null;
  let bestScore = 0;
  for (const [candidateName, isin] of await fuzzyCandidatesLookup(normalized)) {
    const score = fuzzyScore(normalized, candidateName);
    if (score > bestScore) {
      bestIsin = isin;
      bestScore = score;
    }
  }

  if (bestIsin !== null && bestScore >= fuzzyThreshold) {
    return { isin: bestIsin, confidence: bestScore, method: "fuzzy_match" };
  }

  return { isin: null, confidence: 0, method: "unresolved" };
}
