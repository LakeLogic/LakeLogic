"""A temperature or a percentage with no rule gets a plausible range, not 0 to 1000."""

from lakelogic.core.generator import _match_semantic_hint


def test_temperature_and_percent_names_get_plausible_ranges():
    assert "max_value=40" in _match_semantic_hint("temperature_c")
    assert "max_value=40" in _match_semantic_hint("room_temperature")
    assert "max_value=100" in _match_semantic_hint("humidity_pct")
    assert "max_value=100" in _match_semantic_hint("occupancy_percent")
    assert "max_value=100" in _match_semantic_hint("vacancy_percentage")


def test_identifier_and_unrelated_names_are_untouched():
    assert _match_semantic_hint("percent_id") is None or "max_value=100" not in _match_semantic_hint("percent_id")
    assert "max_value=40" not in (_match_semantic_hint("reading") or "")
