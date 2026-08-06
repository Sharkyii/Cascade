import { describe, expect, it } from "vitest";
import {
  bandValues,
  hammingDistance,
  isDuplicate,
  simhash,
  tokenize,
} from "../../src/dedup/simhash";

const RELIANCE_ORIGINAL =
  "Reliance Industries reported a 12% year-on-year rise in consolidated " +
  "net profit for the quarter, driven by strong performance in the " +
  "retail and digital services segments.";

const RELIANCE_WIRE_REPUBLISH =
  "Reliance Industries has reported a 12 percent year on year rise in " +
  "consolidated net profit for the quarter driven by strong performance " +
  "in the retail and digital services segments.";

const UNRELATED =
  "SEBI has proposed new disclosure norms for related-party transactions " +
  "involving listed companies and their promoter entities.";

describe("tokenize", () => {
  it("lowercases and strips punctuation", () => {
    expect(tokenize("Reliance Industries Ltd.")).toEqual(["reliance", "industries", "ltd"]);
  });

  it("handles empty string", () => {
    expect(tokenize("")).toEqual([]);
  });
});

describe("simhash", () => {
  it("identical text has zero distance", () => {
    const a = simhash(RELIANCE_ORIGINAL);
    const b = simhash(RELIANCE_ORIGINAL);
    expect(hammingDistance(a, b)).toBe(0);
  });

  it("near-duplicate text has small distance", () => {
    const a = simhash(RELIANCE_ORIGINAL);
    const b = simhash(RELIANCE_WIRE_REPUBLISH);
    expect(hammingDistance(a, b)).toBeLessThanOrEqual(10);
  });

  it("unrelated text has large distance", () => {
    const a = simhash(RELIANCE_ORIGINAL);
    const b = simhash(UNRELATED);
    expect(hammingDistance(a, b)).toBeGreaterThan(10);
  });

  it("empty text hashes to zero", () => {
    expect(simhash("")).toBe(0n);
  });
});

describe("isDuplicate", () => {
  it("respects the threshold", () => {
    const a = simhash(RELIANCE_ORIGINAL);
    const b = simhash(RELIANCE_ORIGINAL);
    expect(isDuplicate(a, b, 3)).toBe(true);

    const c = simhash(UNRELATED);
    expect(isDuplicate(a, c, 3)).toBe(false);
  });
});

describe("bandValues", () => {
  it("returns the requested band count", () => {
    const fp = simhash(RELIANCE_ORIGINAL);
    const bands = bandValues(fp, 4, 64);
    expect(bands).toHaveLength(4);
    for (const b of bands) {
      expect(b).toBeGreaterThanOrEqual(0n);
      expect(b).toBeLessThan(1n << 16n);
    }
  });

  it("reconstructs the fingerprint", () => {
    const fp = simhash(RELIANCE_ORIGINAL);
    const bands = bandValues(fp, 4, 64);
    const bandBits = 64 / 4;
    let reconstructed = 0n;
    bands.forEach((value, i) => {
      reconstructed |= value << BigInt(bandBits * i);
    });
    expect(reconstructed).toBe(fp);
  });

  it("rejects an uneven split", () => {
    expect(() => bandValues(simhash("x"), 5, 64)).toThrow();
  });
});
