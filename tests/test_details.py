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
    assert g["unit"] == "Bn QAR" and g["frequency"] == "Q" and [(v["period"], v["value"]) for v in g["values"]] == [("2025-07-01", "180.0"), ("2025-10-01", "185.2")]
    # rounded in code to the catalogue's decimals (bn0.0), so the text and the cards agree
    assert g["summary"]["change"] == "5.2" and g["summary"]["last"]["value"] == "185.2" and g["summary"]["change_pct"] == "2.87"
    assert g["source"] == "NPC" and g["result"]["kind"] == "overview"
    assert "not_found" not in facts  # left out of the answer; the note names them
    assert note.startswith("1 of 3 headline indicators")


def test_a_rate_has_no_percentage_change():
    """"Inflation 4.17% -> 2.6%, -1.55 points (-37.25%)": a % change of a % misleads; only the points remain."""
    from kap_platform.workflows import overview
    cpi = {"name_en": "Inflation", "published_detail_id": "e4293295-fb43-46b0-7ac5-08dec461c23d", "unit_en": "%", "format": "0.0", "is_published": True}
    obs = [{"period_start": "2026-03-01", "value": "4.17"}, {"period_start": "2026-04-01", "value": "2.6162"}]
    facts, _ = overview.build(["Inflation"], {"Inflation": cpi}, {"Inflation": ("m", "cms.x.m.overall", obs)})
    s = facts["indicators"][0]["summary"]
    assert "change_pct" not in s and s["change"] == "-1.6" and s["last"]["value"] == "2.6"


def test_overview_for_a_given_year_or_quarter():
    """"What about the economy in 2024?" answered with the latest two readings; the overview takes the asked period."""
    from kap_platform.workflows import overview
    assert overview.period_of("what abou eceomny in 2024") == (2024, None)
    assert overview.period_of("How was the economy in Q4 2025?") == (2025, 4) and overview.period_of("الاقتصاد في 2024-Q2") == (2024, 2)
    assert overview.period_of("الاقتصاد في ٢٠٢٤") == (2024, None) and overview.period_of("How is the economy doing?") is None
    assert overview.frequencies_for(None) == ("m", "q", "a") and overview.frequencies_for((2024, None))[0] == "a" and overview.frequencies_for((2025, 4))[0] == "q"
    years = [{"period_start": f"{y}-01-01", "value": v} for y, v in ((2023, "696.7"), (2024, "715.9"), (2025, "736.6"))]
    assert [o["value"] for o in overview.select(years, "a", (2024, None))] == ["696.7", "715.9"]  # the year and the one before
    assert overview.select(years, "a", (2019, None)) == []
    quarters = [{"period_start": f"2025-{m:02d}-01", "value": str(m)} for m in (1, 4, 7, 10)]
    assert [o["period_start"] for o in overview.select(quarters, "q", (2025, 4))] == ["2025-07-01", "2025-10-01"]
    assert [o["period_start"] for o in overview.select(quarters, "q", (2025, None))] == ["2025-07-01", "2025-10-01"]  # the year's last reading
    assert [o["period_start"] for o in overview.select(quarters, "q", None)] == ["2025-07-01", "2025-10-01"]


def test_sceai_published_changes_are_attached_to_the_values():
    """Growth answered with SCEAI's own vetted figures (Ask AI v2's preferred_change_field), not derived ones."""
    from decimal import Decimal
    facts = {"indicators": [
        {"name": "Real GDP", "unit": "Bn QAR", "external_id": GDP, "values": [{"period": "2025-10-01", "value": "185.17"}, {"period": "2025-07-01", "value": "186.0"}]},
        {"name": "Inflation", "unit": "%", "external_id": "cms.e4293295fb4346b07ac508dec461c23d.m.overall", "values": [{"period": "2026-04-01", "value": "2.6"}]},
    ]}
    rows = [{"detail_id": "fc6dccb5-e101-48bd-6a30-08dea2389ab1", "period": "2025-10-01", "granularity": "quarterly",
             "quarterly_qoq_percent": Decimal("-0.440"), "quarterly_yoy_percent": Decimal("2.9017"), "quarterly_qoq_pp": None},
            {"detail_id": "e4293295-fb43-46b0-7ac5-08dec461c23d", "period": "2026-04-01", "granularity": "monthly",
             "monthly_yoy_pp": Decimal("1.10"), "monthly_mom_pp": Decimal("-1.57"), "monthly_yoy_percent": Decimal("73.3")}]
    out, n = details.attach_changes(facts, rows)
    gdp, cpi = out["indicators"]
    assert n == 2 and gdp["values"][0] == {"period": "2025-10-01", "value": "185.17", "yoy_pct": "2.9017", "prev_pct": "-0.44"}
    assert "yoy_pct" not in gdp["values"][1]  # no published row for Q3 here
    assert cpi["values"][0]["yoy_pp"] == "1.1" and cpi["values"][0]["prev_pp"] == "-1.57" and "yoy_pct" not in cpi["values"][0]  # a rate: points


def test_published_changes_only_for_growth_or_change_questions():
    """The latest inflation rate came with "decreased by 1.55 points from the previous month", unasked."""
    assert not details.asks_for_change("What is the latest inflation rate?") and not details.asks_for_change("ما هو معدل التضخم الأخير؟")
    for q in ("What was the growth rate of Real GDP?", "How has inflation changed?", "Compare Real GDP in 2024 and 2025",
              "Is inflation higher than last year?", "كيف تغير معدل التضخم مقارنة بالشهر السابق؟", "ما هو نمو الناتج المحلي؟"):
        assert details.asks_for_change(q), q
