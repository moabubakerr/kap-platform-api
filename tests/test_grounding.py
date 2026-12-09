"""grounding.assess: a succeeded answer measured against what its steps found, in code (no model call)."""
from kap_platform.workflows import grounding

FACTS = ('{"indicators": [{"name": "Real GDP", "unit": "Bn QAR", "source": "NPC", "values": [{"period": "2025-01-01", "value": "736.638"}, '
         '{"period": "2024-01-01", "value": "715.866", "yoy_pp": "0.52"}], "summary": {"change": "20.772", "change_pct": "2.90"}}, '
         '{"name": "Inflation", "unit": "%", "values": [{"period": "2026-03-01", "value": "4.1694"}]}]}')
OK = {"checks": [], "fallback": False, "by": ["Composer_Agent"]}


def test_every_figure_found_and_every_indicator_sourced():
    g = grounding.assess("Real GDP was 736.64 Bn QAR in 2025, up 2.90% from 715.87 in 2024.", "What is GDP?", "[Data] " + FACTS, OK, "What is GDP?")
    assert g["assessment"] == "supported" and g["problems"] == []
    assert (g["figures"], g["found"], g["unsupported"]) == (5, 5, []) and g["score"] == 1.0
    assert (g["indicators"], g["sourced"], g["unsourced"], g["coverage"]) == (1, 1, [], 1.0)  # Inflation is not used by the answer


def test_an_invented_figure_flags_the_answer():
    g = grounding.assess("Real GDP rose by 25.3 Bn QAR to 736.64 in 2025.", "", FACTS, OK)
    assert g["assessment"] == "flagged" and g["problems"] == ["Figures not in the source data: 25.3"]
    assert g["figures"] == 3 and g["found"] == 2 and g["score"] == 0.667


def test_an_indicator_without_a_source_is_partly_supported():
    g = grounding.assess("Inflation was 4.17% in March 2026.", "", FACTS, OK)
    assert g["assessment"] == "partly" and g["problems"] == ["No source for: Inflation"] and g["coverage"] == 0.0
    assert g["indicators"] == 1 and g["sourced"] == 0


def test_points_written_as_percent_a_failed_check_the_fallback_and_the_language_are_problems():
    g = grounding.assess("Real GDP grew 0.52% in 2024.", "", FACTS, {"checks": [{"label": "Answer Checker", "passed": False, "note": "x"}], "fallback": True, "by": ["Template Fallback"]}, "ما هو الناتج؟")
    assert g["assessment"] == "flagged"
    assert g["problems"][0] == "Written with % but the source gives percentage points: 0.52"
    assert g["problems"][1] == "Answer Checker failed: x" and g["problems"][2] == "The fallback wrote the answer: Template Fallback"
    assert g["problems"][3].startswith("Not in the user's language")


def test_a_greeting_needs_no_evidence():
    g = grounding.assess("Hello! I'm ASK AI. How can I help?", "hi", "", OK, "hi")
    assert g["assessment"] == "none" and g["score"] is None and g["coverage"] is None and g["problems"] == []
    # years alone do not tie an answer to an indicator
    g = grounding.assess("SCEAI publishes its outlook each year since 2024.", "", FACTS, OK)
    assert g["indicators"] == 0 and g["assessment"] == "supported"
