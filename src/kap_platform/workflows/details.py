"""The "Indicator details" tool step: SCEAI's catalogue entry for each indicator in the facts.

KAP's registry keeps a bare unit ("QAR") and no definition, so answers said "736.64 QAR" for a figure in
billions and explained "inflation" from general knowledge. SCEAI's own catalogue (table indicator_details in
the scai_indicators database, read through one of the platform's PostgreSQL sources) has the display format
("bn0.0": billions), the unit in English and Arabic, and the official definitions. This step adds them to the
facts; the composer then writes "185.17 Bn QAR" and quotes SCEAI's definition.

A KAP indicator id `cms.<32 hex>.<a|q|m>.<breakdown>` carries the catalogue's detail id (the hex as a UUID),
matched against indicator_detail_id or published_detail_id. The unit rules follow the Ask AI app's
app/compute/formatting.py (display_unit), so the prose and the cards beside it write a unit the same way.
Pure: no I/O; the runner reads the rows.
"""
from __future__ import annotations

import json
import re
from typing import Any, Mapping

TOOL = "indicator_details"
_CMS = re.compile(r"^cms\.([0-9a-f]{32})\.", re.IGNORECASE)
_SCALE = re.compile(r"^(?P<lead>bn|m|k)?[\d.]*(?P<trail>bn|m|k)?$", re.IGNORECASE)
_WORDS = {"bn": "Bn", "m": "Mn", "k": "K"}
_WORDS_AR = {"bn": "مليار", "m": "مليون", "k": "ألف"}
_NO_UNIT = {"na", "n/a", "none", "-", "null", "count", "number"}
_NO_UNIT_AR = {"غير متاح", "لا ينطبق", "لا يوجد", "العدد", "عدد", "-"}
_DIMENSIONLESS = {"", "count", "number", "na", "n/a", "none", "rank"}
_DIMENSIONLESS_AR = {"", "العدد", "عدد", "غير متاح", "الترتيب"}


def detail_id(external_id: Any) -> str | None:
    """The catalogue's detail id (lower-case UUID) inside a KAP indicator id, or None."""
    m = _CMS.match(str(external_id or "").strip())
    if not m:
        return None
    h = m.group(1).lower()
    return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"


def external_id_of(ind: Any) -> str | None:
    if not isinstance(ind, dict):
        return None
    series = ind.get("series") if isinstance(ind.get("series"), dict) else {}
    return str(ind.get("external_id") or series.get("external_id") or "") or None


def detail_ids(facts: Mapping[str, Any] | None) -> list[str]:
    """The catalogue detail ids of the facts' indicators, each once, in order."""
    out: list[str] = []
    for ind in (facts or {}).get("indicators") or []:
        d = detail_id(external_id_of(ind))
        if d and d not in out:
            out.append(d)
    return out


def scale_of(fmt: Any) -> str | None:
    """'bn' | 'm' | 'k' | None, from SCEAI's Format ('bn0.0', '0.000m', '0.0')."""
    m = _SCALE.match(str(fmt or "").strip())
    scale = (m.group("lead") or m.group("trail")) if m else None
    return scale.lower() if scale else None


def decimals_of(fmt: Any) -> int | None:
    """Decimal places in SCEAI's Format ('bn0.00' → 2, '0.0' → 1, '0' → 0), None without a format
    (the Ask AI app's decimals_from_format, which rounds its cards the same way)."""
    f = str(fmt or "").strip()
    if not f:
        return None
    digits = re.sub(r"[^\d.]", "", f)
    return len(digits.split(".")[-1]) if "." in digits else 0


def display_unit(unit: Any, fmt: Any, arabic: bool = False) -> str:
    """The unit as it is shown beside a figure, scale first: 'QAR' + 'bn0.0' → 'Bn QAR' (Arabic: 'مليار ريال')."""
    u = str(unit or "").strip()
    words, no_unit, dimensionless = (_WORDS_AR, _NO_UNIT_AR, _DIMENSIONLESS_AR) if arabic else (_WORDS, _NO_UNIT, _DIMENSIONLESS)
    if u.lower() in no_unit or u in no_unit:
        u = ""
    if arabic:
        has_scale = any(w in u for w in _WORDS_AR.values())
    else:
        tokens = u.replace(",", " ").split()
        has_scale = False
        for i, t in enumerate(tokens):
            key = {"billion": "bn", "million": "m", "thousand": "k"}.get(t.lower(), t.lower())
            if key in _WORDS:
                tokens[i], has_scale = _WORDS[key], True
        u = " ".join(tokens)
    scale = scale_of(fmt)
    if not scale or has_scale:
        return u
    if u.lower() in dimensionless or u in dimensionless:
        return words[scale]
    return f"{words[scale]} {u}"


def enrich(facts: Mapping[str, Any], rows: list[Mapping[str, Any]]) -> tuple[dict[str, Any], str]:
    """(facts with each indicator's catalogue unit and definition, a note for the run's step)."""
    by_id: dict[str, Mapping[str, Any]] = {}
    for r in rows:
        for key in ("indicator_detail_id", "published_detail_id"):
            if r.get(key):
                by_id.setdefault(str(r[key]).lower(), r)
    out = json.loads(json.dumps(facts))
    notes = []
    for ind in out.get("indicators") or []:
        did = detail_id(external_id_of(ind))
        if not did:
            continue
        name = str(ind.get("name") or did)
        row = by_id.get(did)
        if row is None:
            notes.append(f"{name}: not in the catalogue")
            continue
        added = []
        unit = display_unit(row.get("unit_en"), row.get("format"))
        if unit or row.get("unit_en") is not None:
            ind["unit"] = unit
            added.append(f"unit {unit or '(none)'}")
        places = decimals_of(row.get("format"))
        if places is not None:  # the catalogue's decimals: the app's cards round to them too
            ind["decimals"] = places
            added.append(f"{places} decimal" + ("" if places == 1 else "s"))
        if str(row.get("unit_ar") or "").strip():
            ind["unit_ar"] = display_unit(row.get("unit_ar"), row.get("format"), arabic=True)
        for key, col in (("definition", "definition_en"), ("definition_ar", "definition_ar")):
            if str(row.get(col) or "").strip():
                ind[key] = str(row[col]).strip()
        if ind.get("definition"):
            added.append("definition")
        notes.append(f"{name}: " + (", ".join(added) if added else "nothing to add"))
    return out, "; ".join(notes) + " (from SCEAI's catalogue)" if notes else "No catalogue entries to add."


_PREVIOUS = {"monthly": "monthly_mom", "quarterly": "quarterly_qoq"}  # the change from the previous month or quarter


def _plain(v: Any) -> str | None:
    if v is None or v == "":
        return None
    s = format(v, "f") if not isinstance(v, str) else v
    return s.rstrip("0").rstrip(".") if "." in s else s


def attach_changes(facts: Mapping[str, Any], rows: list[Mapping[str, Any]]) -> tuple[dict[str, Any], int]:
    """(facts with SCEAI's published changes on each value it has them for, how many values got them).

    SCEAI publishes its own vetted changes per period (published_data_points), so a growth question is answered
    with SCEAI's figure rather than one derived here or by a model (Ask AI v2's preferred_change_field).
    On a value: yoy_pct / yoy_pp = year-on-year (in %, or in percentage points for an indicator in %);
    prev_pct / prev_pp = from the previous month or quarter."""
    by = {(str(r.get("detail_id") or "").lower(), str(r.get("period") or "")[:10]): r for r in rows}
    out = json.loads(json.dumps(facts))
    n = 0
    for ind in out.get("indicators") or []:
        did = detail_id(external_id_of(ind))
        if not did:
            continue
        rate = str(ind.get("unit") or "").strip() == "%"
        suffix, key = ("pp", "pp") if rate else ("percent", "pct")
        for v in ind.get("values") or []:
            r = by.get((did, str(v.get("period") or "")[:10])) if isinstance(v, dict) else None
            if not r:
                continue
            gran = str(r.get("granularity") or "").lower()
            yoy = _plain(r.get(f"{gran}_yoy_{suffix}"))
            prev = _plain(r.get(f"{_PREVIOUS[gran]}_{suffix}")) if gran in _PREVIOUS else None
            if yoy is not None:
                v[f"yoy_{key}"] = yoy
            if prev is not None:
                v[f"prev_{key}"] = prev
            n += yoy is not None or prev is not None
    return out, n


_CHANGE_WORDS = re.compile(
    r"\b(grow|grew|growth|change[ds]?|chang|increase[ds]?|decrease[ds]?|rise|rose|risen|fall|fell|fallen|drop(ped)?|"
    r"compare[ds]?|comparison|versus|vs|year[- ]on[- ]year|yoy|quarter[- ]on[- ]quarter|qoq|month[- ]on[- ]month|mom|"
    r"previous|last (year|quarter|month)|trend|higher|lower|up|down)\b"
    r"|نمو|تغير|تغيّر|ارتفع|ارتفاع|انخفض|انخفاض|زيادة|نقص|مقارنة|قارن|السابق|الماضي|اتجاه",
    re.IGNORECASE)


def asks_for_change(question: str) -> bool:
    """Whether the question asks about growth or a change: only then are SCEAI's published changes attached
    (the latest inflation rate came with "decreased by 1.55 points from the previous month", unasked)."""
    return bool(_CHANGE_WORDS.search(question or ""))
