"""The indicator details step's logic: SCEAI's catalogue unit (with its scale) and definitions (pure)."""
from kap_platform.workflows import details

GDP = "cms.fc6dccb5e10148bd6a3008dea2389ab1.a.overall"
ROW = {"indicator_detail_id": "FC6DCCB5-E101-48BD-6A30-08DEA2389AB1", "published_detail_id": None, "unit_en": "QAR", "unit_ar": "ريال قطري",
       "format": "bn0.0", "definition_en": "The value of goods and services produced, at constant prices.", "definition_ar": "قيمة السلع والخدمات بالأسعار الثابتة."}


def test_detail_id_and_units():
    assert details.detail_id(GDP) == "fc6dccb5-e101-48bd-6a30-08dea2389ab1"
    assert details.detail_id("100e9252-65c8-4271-9ec4-6efad34f38e3") is None
    # the same rules as the Ask AI app's formatting.display_unit
    assert details.display_unit("QAR", "bn0.0") == "Bn QAR"
    assert details.display_unit("Count", "0.000m") == "Mn"
    assert details.display_unit("%", "0.0") == "%"
    assert details.display_unit("bn QAR", "bn0.0") == "Bn QAR"  # the scale is not said twice
    assert details.display_unit("NA", "0.00") == ""
    assert details.display_unit("ريال قطري", "bn0.0", arabic=True) == "مليار ريال قطري"


def test_enrich_adds_unit_and_definitions():
    facts = {"indicators": [{"name": "Real GDP", "unit": "QAR", "external_id": GDP, "values": [{"period": "2025-01-01", "value": "736.638"}]},
                            {"name": "Unknown", "external_id": "cms.00000000000000000000000000000000.a.overall"}]}
    assert details.detail_ids(facts) == ["fc6dccb5-e101-48bd-6a30-08dea2389ab1", "00000000-0000-0000-0000-000000000000"]
    out, note = details.enrich(facts, [ROW])
    gdp = out["indicators"][0]
    assert gdp["unit"] == "Bn QAR" and gdp["unit_ar"] == "مليار ريال قطري" and gdp["definition"].startswith("The value of goods")
    assert gdp["definition_ar"].startswith("قيمة") and gdp["values"] == facts["indicators"][0]["values"]
    assert note == "Real GDP: unit Bn QAR, 1 decimal, definition; Unknown: not in the catalogue (from SCEAI's catalogue)"
    assert gdp["decimals"] == 1 and details.decimals_of("bn0.00") == 2 and details.decimals_of("0") == 0 and details.decimals_of(None) is None
    # an id only in the series request is found too
    out, _ = details.enrich({"indicators": [{"name": "Real GDP", "series": {"external_id": GDP}}]}, [ROW])
    assert out["indicators"][0]["unit"] == "Bn QAR"


def test_economy_overview_reads_the_headline_indicators():
    from kap_platform.workflows import overview
    assert overview.names_of("") == overview.NAMES and overview.names_of("Real GDP | Inflation") == ["Real GDP", "Inflation"]
    gdp = {**ROW, "name_en": "Real GDP", "published_detail_id": "fc6dccb5-e101-48bd-6a30-08dea2389ab1", "is_published": True, "is_main": True}
    draft = {**gdp, "published_detail_id": None, "is_published": False}
    cpi = {"name_en": "Inflation", "published_detail_id": "e4293295-fb43-46b0-7ac5-08dec461c23d", "unit_en": "%", "format": "0.0", "is_published": True}
    best = overview.best_rows(["Real GDP", "Inflation", "Trade Balance"], [draft, gdp, cpi])
    assert best["Real GDP"] is gdp and "Trade Balance" not in best  # the published, main detail
    assert [f for f, _ in overview.candidates(gdp)] == ["m", "q", "a"] and overview.candidates(gdp)[1][1] == "cms.fc6dccb5e10148bd6a3008dea2389ab1.q.overall"
    obs = [{"period_start": "2025-07-01", "value": "180.0"}, {"period_start": "2025-10-01", "value": "185.17", "source": "NPC"}, {"period_start": "2025-04-01", "value": "179.5"}]
    facts, note = overview.build(["Real GDP", "Inflation", "Trade Balance"], best, {"Real GDP": ("q", "cms.x.q.overall", obs)})
    g = facts["indicators"][0]
    assert g["unit"] == "Bn QAR" and g["frequency"] == "Q" and [v["period"] for v in g["values"]] == ["2025-07-01", "2025-10-01"]
    assert g["summary"]["change"] == "5.17" and g["summary"]["change_pct"] == "2.87" and g["source"] == "NPC" and g["result"]["kind"] == "overview"
    assert facts["not_found"] == "No recent values in SCEAI's data for: Inflation, Trade Balance"
    assert note.startswith("1 of 3 headline indicators")
