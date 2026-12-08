"""The "Economy overview" tool step: SCEAI's headline indicators, each with its latest value and its change
from the previous period, for "How is Qatar's economy doing?".

A model asked for an overview fetched two indicators (Real GDP, inflation) one tool call at a time. This
step reads a curated list instead, the same lists Ask AI v2 used (HEADLINE_NAMES and DIVERSIFICATION_NAMES
in app/core/graph_v2.py): names are looked up in SCEAI's catalogue (indicator_details), each series is read
from KAP's indicator observations at the finest frequency it has, and the latest change is computed here.
No KAP job and no model call. The list is the step's "names" setting (" | " between names).
Pure: no I/O; the runner reads the catalogue and the observations.
"""
from __future__ import annotations

from typing import Any, Mapping

from . import details, series

NAMES = ["Real GDP", "Non-Hydrocarbon Real GDP", "Inflation", "Trade Balance", "Government Revenues",
         "Non-Hydrocarbon Exports (share of total exports)", "Non-Hydrocarbon Government Revenues as Share of Government Revenues"]
FREQUENCIES = ("m", "q", "a")  # the finest first: the latest reading of each indicator
_FREQ = {"m": "M", "q": "Q", "a": "A"}


def names_of(setting: str | None) -> list[str]:
    names = [n.strip() for n in (setting or "").split("|") if n.strip()]
    return names or list(NAMES)


def best_rows(names: list[str], rows: list[Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    """Name → its catalogue row (published, main detail first), matched without regard to case."""
    by: dict[str, Mapping[str, Any]] = {}
    rank = lambda r: (not r.get("is_published"), r.get("is_main") is not True)  # noqa: E731
    for r in sorted(rows, key=rank):
        key = str(r.get("name_en") or "").strip().lower()
        by.setdefault(key, r)
    return {n: by[n.lower()] for n in names if n.lower() in by}


def candidates(row: Mapping[str, Any]) -> list[tuple[str, str]]:
    """(frequency, KAP external id) to try for a catalogue row, finest first."""
    did = str(row.get("published_detail_id") or row.get("indicator_detail_id") or "").replace("-", "").lower()
    return [(f, f"cms.{did}.{f}.overall") for f in FREQUENCIES] if len(did) == 32 else []


def build(names: list[str], rows: Mapping[str, Mapping[str, Any]], found: Mapping[str, tuple[str, str, list[Mapping[str, Any]]]]) -> tuple[dict[str, Any], str]:
    """(facts, note): one indicator per name that has data, its last two periods and their change.
    found: name → (frequency, external id, observations)."""
    inds, missing = [], []
    for name in names:
        row, hit = rows.get(name), found.get(name)
        if row is None or hit is None:
            missing.append(name)
            continue
        freq, ext, obs = hit
        last_two, _ = series.pick(obs, {"last": 2})
        if not last_two:
            missing.append(name)
            continue
        ind: dict[str, Any] = {"name": str(row.get("name_en") or name), "unit": details.display_unit(row.get("unit_en"), row.get("format")),
                               "external_id": ext, "frequency": _FREQ[freq], "values": series.values_of(last_two),
                               "result": {"kind": "overview", "value": None}}
        summary = series.summary_of(last_two)
        if summary:
            ind["summary"] = summary
        places = details.decimals_of(row.get("format"))
        if places is not None:
            ind["decimals"] = places
        if last_two[-1].get("source"):
            ind["source"] = last_two[-1]["source"]
        inds.append(ind)
    facts: dict[str, Any] = {"indicators": inds}
    if missing:
        facts["not_found"] = "No recent values in SCEAI's data for: " + ", ".join(missing)
    note = f"{len(inds)} of {len(names)} headline indicators" + (f"; none for {', '.join(missing)}" if missing else "") + " (SCEAI's catalogue and KAP's observations)"
    return facts, note
