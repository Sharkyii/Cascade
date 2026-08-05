from resolver import ResolutionResult, fuzzy_score, normalize_name, resolve

RELIANCE_ISIN = "INE002A01018"
TCS_ISIN = "INE467B01029"


def test_normalize_name_strips_suffix_and_punctuation():
    assert normalize_name("Reliance Industries Ltd.") == "reliance industries"
    assert normalize_name("Tata Consultancy Services Pvt. Ltd") == "tata consultancy services"


def test_normalize_name_collapses_whitespace():
    assert normalize_name("  Reliance   Industries  ") == "reliance industries"


def test_normalize_name_empty_input():
    assert normalize_name("") == ""
    assert normalize_name("   ") == ""


def test_fuzzy_score_identical_strings_is_one():
    assert fuzzy_score("Reliance Industries", "Reliance Industries") == 1.0


def test_fuzzy_score_unrelated_strings_is_low():
    assert fuzzy_score("Reliance Industries", "Zomato Limited") < 0.5


def _no_cache_hit(_normalized: str):
    return None


def _no_graph_hit(_normalized: str):
    return None


def _no_fuzzy_candidates(_normalized: str):
    return []


def test_resolve_returns_cache_hit_with_full_confidence():
    result = resolve(
        "Reliance Industries Ltd.",
        cache_lookup=lambda n: RELIANCE_ISIN if n == "reliance industries" else None,
        graph_fulltext_lookup=_no_graph_hit,
        fuzzy_candidates_lookup=_no_fuzzy_candidates,
    )
    assert result == ResolutionResult(isin=RELIANCE_ISIN, confidence=1.0, method="cache")


def test_resolve_falls_through_to_graph_on_cache_miss():
    result = resolve(
        "Reliance Industries",
        cache_lookup=_no_cache_hit,
        graph_fulltext_lookup=lambda n: RELIANCE_ISIN if n == "reliance industries" else None,
        fuzzy_candidates_lookup=_no_fuzzy_candidates,
    )
    assert result.isin == RELIANCE_ISIN
    assert result.method == "graph_fulltext"
    assert result.confidence == 0.95


def test_resolve_falls_through_to_fuzzy_match_above_threshold():
    result = resolve(
        "Relience Industries",  # misspelled
        cache_lookup=_no_cache_hit,
        graph_fulltext_lookup=_no_graph_hit,
        fuzzy_candidates_lookup=lambda n: [
            ("reliance industries", RELIANCE_ISIN),
            ("tata consultancy services", TCS_ISIN),
        ],
    )
    assert result.isin == RELIANCE_ISIN
    assert result.method == "fuzzy_match"
    assert result.confidence >= 0.85


def test_resolve_picks_best_of_multiple_fuzzy_candidates():
    result = resolve(
        "tata consultancy service",  # missing trailing s
        cache_lookup=_no_cache_hit,
        graph_fulltext_lookup=_no_graph_hit,
        fuzzy_candidates_lookup=lambda n: [
            ("reliance industries", RELIANCE_ISIN),
            ("tata consultancy services", TCS_ISIN),
        ],
    )
    assert result.isin == TCS_ISIN
    assert result.method == "fuzzy_match"


def test_resolve_returns_unresolved_below_fuzzy_threshold():
    result = resolve(
        "Some Entirely Different Company",
        cache_lookup=_no_cache_hit,
        graph_fulltext_lookup=_no_graph_hit,
        fuzzy_candidates_lookup=lambda n: [("reliance industries", RELIANCE_ISIN)],
    )
    assert result == ResolutionResult(isin=None, confidence=0.0, method="unresolved")


def test_resolve_returns_unresolved_for_empty_input():
    result = resolve(
        "",
        cache_lookup=_no_cache_hit,
        graph_fulltext_lookup=_no_graph_hit,
        fuzzy_candidates_lookup=_no_fuzzy_candidates,
    )
    assert result == ResolutionResult(isin=None, confidence=0.0, method="unresolved")
