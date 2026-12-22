from simhash import (
    band_values,
    from_signed_64,
    hamming_distance,
    is_duplicate,
    simhash,
    to_signed_64,
    tokenize,
)

RELIANCE_ORIGINAL = (
    "Reliance Industries reported a 12% year-on-year rise in consolidated "
    "net profit for the quarter, driven by strong performance in the "
    "retail and digital services segments."
)

RELIANCE_WIRE_REPUBLISH = (
    "Reliance Industries has reported a 12 percent year on year rise in "
    "consolidated net profit for the quarter driven by strong performance "
    "in the retail and digital services segments."
)

UNRELATED = (
    "SEBI has proposed new disclosure norms for related-party transactions "
    "involving listed companies and their promoter entities."
)


def test_tokenize_lowercases_and_strips_punctuation():
    assert tokenize("Reliance Industries Ltd.") == ["reliance", "industries", "ltd"]


def test_tokenize_empty_string():
    assert tokenize("") == []


def test_identical_text_has_zero_distance():
    a = simhash(RELIANCE_ORIGINAL)
    b = simhash(RELIANCE_ORIGINAL)
    assert hamming_distance(a, b) == 0


def test_near_duplicate_has_small_distance():
    a = simhash(RELIANCE_ORIGINAL)
    b = simhash(RELIANCE_WIRE_REPUBLISH)
    distance = hamming_distance(a, b)
    assert distance <= 10, f"expected near-duplicate texts to be close, got distance={distance}"


def test_unrelated_text_has_large_distance():
    a = simhash(RELIANCE_ORIGINAL)
    b = simhash(UNRELATED)
    distance = hamming_distance(a, b)
    assert distance > 10, f"expected unrelated texts to be far apart, got distance={distance}"


def test_is_duplicate_respects_threshold():
    a = simhash(RELIANCE_ORIGINAL)
    b = simhash(RELIANCE_ORIGINAL)
    assert is_duplicate(a, b, threshold=3) is True

    c = simhash(UNRELATED)
    assert is_duplicate(a, c, threshold=3) is False


def test_empty_text_hashes_to_zero():
    assert simhash("") == 0


def test_band_values_returns_requested_band_count():
    fp = simhash(RELIANCE_ORIGINAL)
    bands = band_values(fp, num_bands=4, hashbits=64)
    assert len(bands) == 4
    assert all(0 <= b < (1 << 16) for b in bands)


def test_band_values_reconstructs_fingerprint():
    fp = simhash(RELIANCE_ORIGINAL)
    bands = band_values(fp, num_bands=4, hashbits=64)
    band_bits = 64 // 4
    reconstructed = 0
    for i, value in enumerate(bands):
        reconstructed |= value << (band_bits * i)
    assert reconstructed == fp


def test_band_values_rejects_uneven_split():
    import pytest

    with pytest.raises(ValueError):
        band_values(simhash("x"), num_bands=5, hashbits=64)


def test_to_signed_64_round_trips_low_half():
    fp = 12345
    assert from_signed_64(to_signed_64(fp)) == fp


def test_to_signed_64_round_trips_top_bit_set():
    # The exact case that overflowed Avro's signed long before this fix:
    # a fingerprint at or above 2**63 is unsigned-only and needs the
    # two's-complement reinterpretation to serialize.
    fp = (1 << 63) + 42
    signed = to_signed_64(fp)
    assert signed < 0
    assert from_signed_64(signed) == fp


def test_to_signed_64_max_unsigned_value():
    fp = (1 << 64) - 1
    assert from_signed_64(to_signed_64(fp)) == fp


def test_to_signed_64_matches_real_simhash_output():
    # simhash() output is used as-is in production; round-trip it for
    # real, not just synthetic edge-case integers.
    fp = simhash(RELIANCE_ORIGINAL)
    assert from_signed_64(to_signed_64(fp)) == fp


def _simhash_reference(text):
    """The original pure-Python loop, kept here to prove the numpy version
    gives exactly the same fingerprints."""
    from simhash import _token_hash

    tokens = tokenize(text)
    if not tokens:
        return 0
    weights = [0] * 64
    for token in tokens:
        h = _token_hash(token)
        for bit in range(64):
            weights[bit] += 1 if (h >> bit) & 1 else -1
    return sum(1 << bit for bit in range(64) if weights[bit] > 0)


def test_numpy_simhash_matches_original_loop():
    import random

    rng = random.Random(3)
    vocab = [f"w{i}" for i in range(500)] + ["reliance", "ltd", "board", "2026"]
    texts = [RELIANCE_ORIGINAL, RELIANCE_WIRE_REPUBLISH, UNRELATED, "", "!!!", "a a a b"]
    texts += [" ".join(rng.choices(vocab, k=rng.randint(1, 600))) for _ in range(200)]
    for t in texts:
        assert simhash(t) == _simhash_reference(t), t[:40]
