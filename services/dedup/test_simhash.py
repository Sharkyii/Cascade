from simhash import (
    band_values,
    hamming_distance,
    is_duplicate,
    simhash,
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
