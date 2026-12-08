"""The "Indicator series" tool step: every value of an indicator over a range, from KAP's observations API.

KAP's value tools refuse a period the user did not write ("Do not guess a year"), so an agent cannot
collect a trend one period at a time, and asking period by period is slow anyway (one model call each).
Instead the data agent names the indicator (find_indicator's `external_id`) and the range, and this step
reads the whole series in one call and puts the values into the facts for the composer and the check.

The facts are the data agent's JSON reply. An indicator asks for its series with
    "series": {"external_id": "cms.….a.overall", "from": "2020" | "2020-04-01" | null, "to": … | null,
               "last_years": 3 | null, "last": 8 | null}
(`external_id` may also sit on the indicator itself). Indicators without it are passed on unchanged.
Pure: no I/O; the runner fetches the observations.
"""
from __future__ import annotations

import json
import re
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any, Mapping

MAX_POINTS = 40  # the newest values of a long series; the chart and the composer need no more
_DATE = re.compile(r"^(\d{4})(?:-(\d{2})(?:-(\d{2}))?)?")


def parse_facts(text: str | None) -> dict[str, Any] | None:
    """The data step's JSON object ({"indicators": [...]}), or None when the text is not one."""
    t = (text or "").strip().removeprefix("```json").removeprefix("```").removesuffix("```").strip()
    m = re.search(r"\{.*\}", t, re.DOTALL)
    if not m:
        return None
    try:
        out = json.loads(m.group(0))
    except ValueError:
        return None
    return out if isinstance(out, dict) and isinstance(out.get("indicators"), list) else None


def request_of(ind: Any) -> dict[str, Any] | None:
    """The series an indicator asks for (with its external_id), or None."""
    if not isinstance(ind, dict):
        return None
    spec = ind.get("series")
    spec = dict(spec) if isinstance(spec, dict) else None
    if spec is None:
        return None
    ext = str(spec.get("external_id") or ind.get("external_id") or "").strip()
    if not ext:
        return None
    spec["external_id"] = ext
    return spec


def requests(facts: Mapping[str, Any] | None) -> list[str]:
    """The external ids whose series the facts ask for, each once, in order."""
    out: list[str] = []
    for ind in (facts or {}).get("indicators") or []:
        spec = request_of(ind)
        if spec and spec["external_id"] not in out:
            out.append(spec["external_id"])
    return out


def _bound(v: Any, end: bool) -> str | None:
    """A year or a date as an ISO date: "2020" → 2020-01-01 (from) or 2020-12-31 (to)."""
    m = _DATE.match(str(v or "").strip())
    if not m:
        return None
    y, mo, d = m.group(1), m.group(2), m.group(3)
    if mo is None:
        return f"{y}-12-31" if end else f"{y}-01-01"
    if d is None:
        return f"{y}-{mo}-31" if end else f"{y}-{mo}-01"
    return f"{y}-{mo}-{d}"


def _int(v: Any) -> int | None:
    try:
        n = int(str(v).strip())
    except (TypeError, ValueError):
        return None
    return n if n > 0 else None


def pick(observations: list[Mapping[str, Any]], spec: Mapping[str, Any], max_points: int = MAX_POINTS) -> tuple[list[Mapping[str, Any]], bool]:
    """(rows in period order, cut): the observations in the asked range, at most `max_points` (the newest)."""
    by_period: dict[str, Mapping[str, Any]] = {}
    for o in observations:
        p = str(o.get("period_start") or "")[:10]
        if p and o.get("value") not in (None, ""):
            by_period[p] = o  # one value per period: the last listed
    rows = [by_period[p] for p in sorted(by_period)]
    lo, hi = _bound(spec.get("from"), False), _bound(spec.get("to"), True)
    rows = [o for o in rows if (lo is None or str(o["period_start"])[:10] >= lo) and (hi is None or str(o["period_start"])[:10] <= hi)]
    years = _int(spec.get("last_years"))
    if years and rows:
        latest = int(str(rows[-1]["period_start"])[:4])
        rows = [o for o in rows if int(str(o["period_start"])[:4]) > latest - years]
    last = _int(spec.get("last"))
    if last:
        rows = rows[-last:]
    cut = len(rows) > max_points
    return rows[-max_points:], cut


def values_of(rows: list[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The facts' values: the period's first day (as the value tools give it), its type, the value as KAP
    stores it (a string: digit for digit), and the review flag."""
    return [{"period": str(o["period_start"])[:10], "period_type": o.get("period_type"), "value": o["value"],
             "flag": "needs review" if o.get("status") == "needs_review" else None} for o in rows]


def summary_of(rows: list[Mapping[str, Any]]) -> dict[str, Any] | None:
    """First, last, highest, lowest and the change first → last, computed here so the composer only copies
    them (a model picking the highest out of a list is a model choosing a number). Values stay KAP's strings;
    the change is exact, its percentage rounded to 2 decimals. None for fewer than two values."""
    pts = []
    for o in rows:
        try:
            pts.append((str(o["period_start"])[:10], str(o["value"]), Decimal(str(o["value"]))))
        except (InvalidOperation, KeyError):
            continue
    if len(pts) < 2:
        return None
    point = lambda p: {"period": p[0], "value": p[1]}  # noqa: E731
    first, last = pts[0], pts[-1]
    out: dict[str, Any] = {"first": point(first), "last": point(last),
                           "highest": point(max(pts, key=lambda p: p[2])), "lowest": point(min(pts, key=lambda p: p[2])),
                           "change": _plain(last[2] - first[2])}
    if first[2] != 0:
        out["change_pct"] = _plain(((last[2] - first[2]) / abs(first[2]) * 100).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
    return out


def _plain(d: Decimal) -> str:
    """A decimal without exponent notation or trailing zeros: 64.705868, 9.63, 12."""
    s = format(d, "f")
    return s.rstrip("0").rstrip(".") if "." in s else s


def fill(facts: Mapping[str, Any], fetched: Mapping[str, list[Mapping[str, Any]]], max_points: int = MAX_POINTS) -> tuple[dict[str, Any], str]:
    """(facts with every asked series filled in, a note for the run's step)."""
    out = json.loads(json.dumps(facts))
    notes, missing = [], []
    for ind in out.get("indicators") or []:
        spec = request_of(ind)
        if spec is None:
            continue
        name = str(ind.get("name") or spec["external_id"])
        rows, cut = pick(fetched.get(spec["external_id"]) or [], spec, max_points)
        ind["external_id"] = spec["external_id"]
        if not rows:
            ind["values"] = []
            missing.append(name)
            notes.append(f"{name}: no values in that range")
            continue
        ind["values"] = values_of(rows)
        summary = summary_of(rows)
        if summary:
            if str(ind.get("unit") or "").strip() == "%":  # a rate changes by points; a % change of a % misleads
                summary.pop("change_pct", None)
            ind["summary"] = summary
        result = ind.get("result") if isinstance(ind.get("result"), dict) else {}
        ind["result"] = {**result, "kind": result.get("kind") or "trend", "value": result.get("value")}
        if not ind.get("source") and rows[-1].get("source"):
            ind["source"] = rows[-1]["source"]
        span = f"{ind['values'][0]['period']} to {ind['values'][-1]['period']}"
        notes.append(f"{name}: {len(rows)} values, {span}" + (f" (the newest {max_points})" if cut else ""))
    if missing:
        text = "No values in SCEAI's data for the asked range: " + ", ".join(missing)
        out["not_found"] = f"{out['not_found']}; {text}" if out.get("not_found") else text
    return out, "; ".join(notes) + " (from KAP's indicator observations)"


# ---------------------------------------------------------------- "latest" means the finest frequency
_FINER = {"A": ("m", "q"), "Q": ("m",)}
_CMS_ID = re.compile(r"^(cms\.[0-9a-f]{32})\.([aqm])\.(.+)$", re.IGNORECASE)
_ANNUAL_WORDS = re.compile(r"\b(year|yearly|annual|annually)\b|سنوي|سنة|عام", re.IGNORECASE)


def finer_candidates(ind: Any) -> list[tuple[str, str]]:
    """(frequency, external id) of the same indicator at finer frequencies, finest first, when the facts answer a
    "latest" question with an annual or quarterly value (the data agent took Real GDP 2025 for the latest, not Q4 2025)."""
    if not isinstance(ind, dict) or (ind.get("result") or {}).get("kind") != "latest" or ind.get("series"):
        return []
    m = _CMS_ID.match(str(ind.get("external_id") or ""))
    freq = str(ind.get("frequency") or (m.group(2) if m else "")).upper()
    if not m or freq not in _FINER:
        return []
    return [(f.upper(), f"{m.group(1)}.{f}.{m.group(3)}") for f in _FINER[freq]]


def asks_for_annual(question: str) -> bool:
    return bool(_ANNUAL_WORDS.search(question or ""))


def use_latest(ind: dict[str, Any], freq: str, ext: str, observations: list[Mapping[str, Any]]) -> bool:
    """Replace the indicator's value with the newest reading of the finer series, when it is not older. True if done."""
    rows, _ = pick(observations, {"last": 1})
    if not rows:
        return False
    current = max((str(v.get("period") or "")[:10] for v in ind.get("values") or [] if isinstance(v, dict)), default="")
    if str(rows[-1]["period_start"])[:10] < current:
        return False
    ind.update(external_id=ext, frequency=freq, values=values_of(rows), result={"kind": "latest", "value": None})
    return True
