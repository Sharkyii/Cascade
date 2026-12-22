"""MinHash dedup decision: pure tests, nothing else running."""

import random
import subprocess
import sys
from pathlib import Path

from services.dedup.minhash import (
    NUM_BANDS,
    NUM_PERM,
    band_keys,
    decode,
    encode,
    is_near_duplicate,
    signature,
    similarity,
)

NOTICE = (
    "Reliance Industries Limited has informed the exchange that a meeting of the board of "
    "directors will be held on January 16, 2027 to consider and approve the unaudited "
    "financial results for the quarter ended December 31, 2026 and to consider an interim dividend."
)
# Same notice, one word changed: a typical re-publication.
NOTICE_EDITED = NOTICE.replace("consider and approve", "consider and adopt")
UNRELATED = "SEBI has proposed new disclosure norms for related-party transactions involving listed companies."

# Two *different* real-style SEBI orders: same template, different people.
# Formulaic filings like these must not be merged.
ORDER_A = (
    "General Remittance Order dated December 17, 2026 against Sunil Kumar Mehta "
    "in the matter of Brightline Agro Limited"
)
ORDER_B = (
    "General Remittance Order dated December 17, 2026 against Anita Rao Deshpande "
    "in the matter of Kaveri Textiles Limited"
)


def test_identical_text_is_similarity_one():
    assert similarity(signature(NOTICE), signature(NOTICE)) == 1.0


def test_one_word_edit_is_a_near_duplicate():
    assert is_near_duplicate(signature(NOTICE), signature(NOTICE_EDITED))


def test_unrelated_text_is_not():
    assert not is_near_duplicate(signature(NOTICE), signature(UNRELATED))


def test_same_template_different_parties_is_not_a_duplicate():
    assert not is_near_duplicate(signature(ORDER_A), signature(ORDER_B))


def test_empty_text_has_no_signature_and_never_matches():
    assert signature("") == []
    assert signature("!!! ...") == []
    assert not is_near_duplicate([], [])


def test_short_text_still_gets_a_signature():
    assert len(signature("Board meeting")) == NUM_PERM


def test_near_duplicates_share_at_least_one_band():
    """LSH only finds pairs that share a band; check it does for edited copies."""
    rng = random.Random(1)
    vocab = [f"w{i}" for i in range(5000)]
    for _ in range(200):
        words = rng.choices(vocab, k=60)
        edited = list(words)
        edited[rng.randrange(len(edited))] = rng.choice(vocab)
        a, b = signature(" ".join(words)), signature(" ".join(edited))
        assert set(band_keys(a)) & set(band_keys(b))


def test_band_keys_and_encoding():
    sig = signature(NOTICE)
    assert len(band_keys(sig)) == NUM_BANDS
    assert all(0 <= v < 2**32 for v in sig)
    assert decode(encode(sig)) == sig
    assert len(encode(sig)) == NUM_PERM * 8  # 4 bytes each, as hex


def test_signature_is_stable_across_processes():
    """Signatures are stored in Redis and compared later, by other
    processes, so they must not depend on per-process randomness."""
    repo_root = Path(__file__).resolve().parents[2]
    code = "from services.dedup.minhash import signature; print(signature('board meeting outcome today')[:5])"
    out = subprocess.run([sys.executable, "-c", code], cwd=repo_root, capture_output=True, text=True, check=True)
    assert out.stdout.strip() == str(signature("board meeting outcome today")[:5])
