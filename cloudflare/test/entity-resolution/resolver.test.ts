import { describe, expect, it } from "vitest";
import { fuzzyScore, normalizeName, resolve } from "../../src/entity-resolution/resolver";

const RELIANCE_ISIN = "INE002A01018";
const TCS_ISIN = "INE467B01029";

describe("normalizeName", () => {
  it("strips suffix and punctuation", () => {
    expect(normalizeName("Reliance Industries Ltd.")).toBe("reliance industries");
    expect(normalizeName("Tata Consultancy Services Pvt. Ltd")).toBe("tata consultancy services");
  });

  it("collapses whitespace", () => {
    expect(normalizeName("  Reliance   Industries  ")).toBe("reliance industries");
  });

  it("handles empty input", () => {
    expect(normalizeName("")).toBe("");
    expect(normalizeName("   ")).toBe("");
  });
});

describe("fuzzyScore", () => {
  it("identical strings score 1", () => {
    expect(fuzzyScore("Reliance Industries", "Reliance Industries")).toBe(1.0);
  });

  it("unrelated strings score low", () => {
    expect(fuzzyScore("Reliance Industries", "Zomato Limited")).toBeLessThan(0.5);
  });
});

const noCacheHit = async (_n: string) => null;
const noGraphHit = async (_n: string) => null;
const noFuzzyCandidates = async (_n: string): Promise<Array<[string, string]>> => [];

describe("resolve", () => {
  it("returns a cache hit with full confidence", async () => {
    const result = await resolve(
      "Reliance Industries Ltd.",
      async (n) => (n === "reliance industries" ? RELIANCE_ISIN : null),
      noGraphHit,
      noFuzzyCandidates,
    );
    expect(result).toEqual({ isin: RELIANCE_ISIN, confidence: 1.0, method: "cache" });
  });

  it("falls through to graph fulltext on a cache miss", async () => {
    const result = await resolve(
      "Reliance Industries",
      noCacheHit,
      async (n) => (n === "reliance industries" ? RELIANCE_ISIN : null),
      noFuzzyCandidates,
    );
    expect(result.isin).toBe(RELIANCE_ISIN);
    expect(result.method).toBe("graph_fulltext");
    expect(result.confidence).toBe(0.95);
  });

  it("falls through to fuzzy match above the threshold", async () => {
    const result = await resolve(
      "Relience Industries", // misspelled
      noCacheHit,
      noGraphHit,
      async () => [
        ["reliance industries", RELIANCE_ISIN],
        ["tata consultancy services", TCS_ISIN],
      ],
    );
    expect(result.isin).toBe(RELIANCE_ISIN);
    expect(result.method).toBe("fuzzy_match");
    expect(result.confidence).toBeGreaterThanOrEqual(0.85);
  });

  it("picks the best of multiple fuzzy candidates", async () => {
    const result = await resolve(
      "tata consultancy service", // missing trailing s
      noCacheHit,
      noGraphHit,
      async () => [
        ["reliance industries", RELIANCE_ISIN],
        ["tata consultancy services", TCS_ISIN],
      ],
    );
    expect(result.isin).toBe(TCS_ISIN);
    expect(result.method).toBe("fuzzy_match");
  });

  it("returns unresolved below the fuzzy threshold", async () => {
    const result = await resolve(
      "Some Entirely Different Company",
      noCacheHit,
      noGraphHit,
      async () => [["reliance industries", RELIANCE_ISIN]],
    );
    expect(result).toEqual({ isin: null, confidence: 0, method: "unresolved" });
  });

  it("returns unresolved for empty input", async () => {
    const result = await resolve("", noCacheHit, noGraphHit, noFuzzyCandidates);
    expect(result).toEqual({ isin: null, confidence: 0, method: "unresolved" });
  });
});
