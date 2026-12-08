"""The indicator series step's logic and the numeric check in code (pure functions)."""
import json

from kap_platform.workflows import decide, series

EXT = "cms.ab.q.overall"
OBS = [{"period_type": "quarter", "period_start": f"{y}-{m:02d}-01", "value": f"{100 + i}", "status": "valid", "source": "NPC"}
       for i, (y, m) in enumerate((y, m) for y in (2022, 2023, 2024, 2025) for m in (1, 4, 7, 10))]


def facts(spec, **ind):
    return {"language": "en", "indicators": [{"name": "Real GDP", "unit": "QAR", "values": [], "series": spec, **ind}], "not_found": None}


def periods(rows):
    return [str(o["period_start"]) for o in rows]


def test_parse_facts_and_requests():
    text = "```json\n" + json.dumps(facts({"external_id": EXT})) + "\n```"
    f = series.parse_facts(text)
    assert f is not None and series.requests(f) == [EXT]
    assert series.parse_facts("Real GDP rose.") is None and series.parse_facts('{"answer": 1}') is None
    # the id may sit on the indicator; without one nothing is asked
    assert series.requests(facts({}, external_id=EXT)) == [EXT]
    assert series.requests(facts({"from": "2020"})) == [] and series.requests({"indicators": [{"name": "x"}]}) == []


def test_pick_ranges():
    assert periods(series.pick(OBS, {"from": "2024", "to": "2024"})[0]) == ["2024-01-01", "2024-04-01", "2024-07-01", "2024-10-01"]
    assert periods(series.pick(OBS, {"from": "2025-04-01"})[0]) == ["2025-04-01", "2025-07-01", "2025-10-01"]
    assert periods(series.pick(OBS, {"last_years": 1})[0])[0] == "2025-01-01"
    assert len(series.pick(OBS, {"last_years": 2})[0]) == 8
    assert periods(series.pick(OBS, {"last": 2})[0]) == ["2025-07-01", "2025-10-01"]
    rows, cut = series.pick(OBS, {}, max_points=5)
    assert cut and periods(rows)[0] == "2024-10-01" and len(rows) == 5  # the newest five
    rows, cut = series.pick(list(reversed(OBS)) + [{"period_start": "2026-01-01", "value": None}], {})
    assert not cut and len(rows) == 16 and periods(rows) == sorted(periods(rows))  # sorted, empty values dropped


def test_fill_values_flags_and_not_found():
    obs = OBS[:3] + [{**OBS[3], "status": "needs_review"}]
    out, note = series.fill(facts({"external_id": EXT, "from": "2022"}), {EXT: obs})
    ind = out["indicators"][0]
    assert [v["value"] for v in ind["values"]] == ["100", "101", "102", "103"] and ind["values"][3]["flag"] == "needs review"
    assert ind["values"][0] == {"period": "2022-01-01", "period_type": "quarter", "value": "100", "flag": None}
    assert ind["result"] == {"kind": "trend", "value": None} and ind["source"] == "NPC" and ind["external_id"] == EXT
    assert note == "Real GDP: 4 values, 2022-01-01 to 2022-10-01 (from KAP's indicator observations)"
    out, note = series.fill(facts({"external_id": EXT, "from": "2030"}), {EXT: OBS})
    assert out["indicators"][0]["values"] == [] and out["not_found"] == "No values in SCEAI's data for the asked range: Real GDP"
    assert "no values in that range" in note


def test_numbers_check_in_code():
    evidence = '{"values": [{"period": "2025-10-01", "value": "185.1734"}, {"period": "2025-01-01", "value": "64549"}], "change": "-2.6162"}'
    ok, why = decide.check_numbers("Real GDP was 185.17 QAR billion in Q4 2025, and 64,549 in 2025; it fell 2.62%.", "What is the latest Real GDP?", evidence)
    assert ok and why == "all 4 figures match the source data"  # 185.17, 2025, 64549, 2.62 (Q4 is a period, not a figure)
    assert decide.check_numbers("It was 185.2 and 185 in 2025-Q4.", "", evidence)[0]  # coarser rounding is still the same figure
    ok, why = decide.check_numbers("Real GDP was 185.18 in 2024.", "", evidence)
    assert not ok and why == "not in the source data: 185.18, 2024"
    assert decide.check_numbers("الناتج ١٨٥٫١٧ في ٢٠٢٥", "", evidence)[0]  # Arabic-Indic digits
    assert decide.check_numbers("Over the last 3 years it rose.", "the last 3 years", "")[0]  # from the question
    assert decide.check_numbers("No figures here.", "", "") == (True, "the answer states no figures")
    assert decide.check_numbers("It was 1.5.", "", "id 1" + "9" * 40)[0] is False  # long digit runs do not break the check
