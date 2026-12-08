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

import re
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any, Mapping

from . import details, series

NAMES = ["Real GDP", "Non-Hydrocarbon Real GDP", "Inflation", "Trade Balance", "Government Revenues",
         "Non-Hydrocarbon Exports (share of total exports)", "Non-Hydrocarbon Government Revenues as Share of Government Revenues"]
FREQUENCIES = ("m", "q", "a")  # the finest first: the latest reading of each indicator
_FREQ = {"m": "M", "q": "Q", "a": "A"}


def _round(value: Any, places: int) -> str:
    """A value rounded half up to SCEAI's decimal places, as a plain string; unchanged when not a number."""
    try:
        d = Decimal(str(value)).quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError):
        return str(value)
    return format(d, "f")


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


_YEAR = re.compile(r"(?<!\d)((?:19|20)\d\d)(?!\d)")
_QUARTER = re.compile(r"(?:\bQ([1-4])\b|(?<=-)Q([1-4])\b)", re.IGNORECASE)


def period_of(text: str) -> tuple[int, int | None] | None:
    """(year, quarter or None) named in the user's message ("in 2024", "Q4 2024", "2024-Q4"), else None: the latest."""
    t = (text or "").translate(str.maketrans("٠١٢٣٤٥٦٧٨٩", "0123456789"))
    y = _YEAR.search(t)
    if not y:
        return None
    q = _QUARTER.search(t)
    return int(y.group(1)), int(q.group(1) or q.group(2)) if q else None


def frequencies_for(period: tuple[int, int | None] | None) -> tuple[str, ...]:
    """Which series to try first: the latest reading → the finest; a year → its annual value; a quarter → quarterly."""
    if period is None:
        return FREQUENCIES
    return ("q", "m", "a") if period[1] else ("a", "q", "m")


def candidates(row: Mapping[str, Any], freqs: tuple[str, ...] = FREQUENCIES) -> list[tuple[str, str]]:
    """(frequency, KAP external id) to try for a catalogue row, in the given order."""
    did = str(row.get("published_detail_id") or row.get("indicator_detail_id") or "").replace("-", "").lower()
    return [(f, f"cms.{did}.{f}.overall") for f in freqs] if len(did) == 32 else []


def select(obs: list[Mapping[str, Any]], freq: str, period: tuple[int, int | None] | None) -> list[Mapping[str, Any]]:
    """The reading for the period and the one before it, oldest first. No period: the latest two. A year: its
    annual value, or the last reading within it; a quarter: that quarter, or its last month."""
    rows, _ = series.pick(obs, {}, max_points=10_000)
    if period is None:
        return rows[-2:]
    year, quarter = period
    lo, hi = (f"{year}-{3 * quarter - 2:02d}-01", f"{year}-{3 * quarter:02d}-31") if quarter else (f"{year}-01-01", f"{year}-12-31")
    if freq == "a":
        lo = f"{year}-01-01"
    within = [i for i, o in enumerate(rows) if lo <= str(o["period_start"])[:10] <= hi]
    if not within:
        return []
    i = within[-1]
    return rows[max(0, i - 1): i + 1]


def build(names: list[str], rows: Mapping[str, Mapping[str, Any]], found: Mapping[str, tuple[str, str, list[Mapping[str, Any]]]],
          period: tuple[int, int | None] | None = None) -> tuple[dict[str, Any], str]:
    """(facts, note): one indicator per name that has data for the period (None: the latest), that reading and
    the one before it, and their change. found: name → (frequency, external id, observations)."""
    inds, missing = [], []
    for name in names:
        row, hit = rows.get(name), found.get(name)
        if row is None or hit is None:
            missing.append(name)
            continue
        freq, ext, obs = hit
        last_two = select(obs, freq, period)
        if not last_two:
            missing.append(name)
            continue
        ind: dict[str, Any] = {"name": str(row.get("name_en") or name), "unit": details.display_unit(row.get("unit_en"), row.get("format")),
                               "external_id": ext, "frequency": _FREQ[freq], "values": series.values_of(last_two),
                               "result": {"kind": "overview", "value": None}}
        summary = series.summary_of(last_two)
        places = details.decimals_of(row.get("format"))
        if places is not None:  # rounded here to SCEAI's decimals: the composer copies them, the cards show the same
            ind["decimals"] = places
            for v in ind["values"]:
                v["value"] = _round(v["value"], places)
            if summary:
                for k in ("first", "last", "highest", "lowest"):
                    summary[k]["value"] = _round(summary[k]["value"], places)
                summary["change"] = _round(summary["change"], places)
        if summary:
            if ind["unit"].strip() == "%":  # a rate: its change is in points; a % change of a % misleads (-37.25% for 4.17 → 2.6)
                summary.pop("change_pct", None)
            ind["summary"] = summary
        if last_two[-1].get("source"):
            ind["source"] = last_two[-1]["source"]
        inds.append(ind)
    # indicators without recent values are left out of the answer; the step's note says which
    facts: dict[str, Any] = {"indicators": inds}
    when = "latest" if period is None else (f"Q{period[1]} {period[0]}" if period[1] else str(period[0]))
    note = f"{len(inds)} of {len(names)} headline indicators, {when}" + (f"; none for {', '.join(missing)}" if missing else "") + " (SCEAI's catalogue and KAP's observations)"
    return facts, note
