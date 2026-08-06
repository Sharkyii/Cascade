/**
 * SimHash-based near-duplicate detection.
 *
 * TypeScript port of services/dedup/simhash.py for the Cloudflare Workers
 * runtime (see docs/DEPLOYMENT.md). Same shape, same test cases, one
 * deliberate difference: Python's version hashes each token with blake2b
 * (via the sync `hashlib` module); this version uses FNV-1a instead, kept
 * fully synchronous rather than reaching for `crypto.subtle.digest`, which
 * is Promise-based and would force every call in this hot loop to be async
 * for no real benefit -- SimHash only needs a well-distributed hash, not a
 * cryptographic one. The two implementations will *not* produce identical
 * fingerprints for the same text; each is only compared against itself
 * within its own runtime, so that's fine.
 */

const HASH_BITS = 64;
const DEFAULT_NUM_BANDS = 4;

const TOKEN_RE = /[a-z0-9]+/g;

const MASK_64 = (1n << 64n) - 1n;
const FNV_OFFSET_BASIS = 0xcbf29ce484222325n;
const FNV_PRIME = 0x100000001b3n;

export function tokenize(text: string): string[] {
  return text.toLowerCase().match(TOKEN_RE) ?? [];
}

function fnv1a64(token: string): bigint {
  const bytes = new TextEncoder().encode(token);
  let hash = FNV_OFFSET_BASIS;
  for (const byte of bytes) {
    hash ^= BigInt(byte);
    hash = (hash * FNV_PRIME) & MASK_64;
  }
  return hash;
}

/**
 * Compute a `hashbits`-bit SimHash fingerprint of `text`.
 *
 * Each distinct token casts one +1/-1 vote per bit of its own hash,
 * weighted by how many times it appears; a fingerprint bit is set where
 * the vote total is positive.
 */
export function simhash(text: string, hashbits: number = HASH_BITS): bigint {
  const tokens = tokenize(text);
  if (tokens.length === 0) return 0n;

  const weights = new Array<number>(hashbits).fill(0);
  for (const token of tokens) {
    const tokenHash = fnv1a64(token);
    for (let bit = 0; bit < hashbits; bit++) {
      if ((tokenHash >> BigInt(bit)) & 1n) {
        weights[bit] = weights[bit]! + 1;
      } else {
        weights[bit] = weights[bit]! - 1;
      }
    }
  }

  let fingerprint = 0n;
  for (let bit = 0; bit < hashbits; bit++) {
    if (weights[bit]! > 0) {
      fingerprint |= 1n << BigInt(bit);
    }
  }
  return fingerprint;
}

export function hammingDistance(a: bigint, b: bigint): number {
  let x = a ^ b;
  let count = 0;
  while (x > 0n) {
    count += Number(x & 1n);
    x >>= 1n;
  }
  return count;
}

/**
 * Split a fingerprint into `numBands` equal-width bands, band 0 holding the
 * least significant bits. Each returned value is the suffix used in the
 * Redis key `dd:band:{i}:{value}` for that band.
 */
export function bandValues(
  fingerprint: bigint,
  numBands: number = DEFAULT_NUM_BANDS,
  hashbits: number = HASH_BITS,
): bigint[] {
  if (hashbits % numBands !== 0) {
    throw new Error(`${hashbits} bits does not split evenly into ${numBands} bands`);
  }
  const bandBits = hashbits / numBands;
  const mask = (1n << BigInt(bandBits)) - 1n;
  const bands: bigint[] = [];
  for (let i = 0; i < numBands; i++) {
    bands.push((fingerprint >> BigInt(bandBits * i)) & mask);
  }
  return bands;
}

/**
 * Two fingerprints are duplicates if their Hamming distance is at or below
 * `threshold` bits out of 64. 3 is a provisional default pending tuning
 * against real data (spec section 8.1); see docs/EVALUATION.md.
 */
export function isDuplicate(a: bigint, b: bigint, threshold: number = 3): boolean {
  return hammingDistance(a, b) <= threshold;
}
