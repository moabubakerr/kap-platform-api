"""A plain answer written from the facts payload, for the fallback step ("Return a template answer" with
the setting facts = 1).

When the composer's answer fails the numeric check twice, or the composer itself fails, the user used to get
a fixed "ASK AI could not confirm this" although the data step had already found the figures. Ask AI v2's
code engine rendered a template from its facts payload in that case; this is the same idea for the
workflow: every figure comes straight from the payload (nothing is computed), so it needs no check.
Pure: no I/O.
"""
from __future__ import annotations

import re
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any, Mapping

MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"]
MONTHS_AR = ["يناير", "فبراير", "مارس", "أبريل", "مايو", "يونيو", "يوليو", "أغسطس", "سبتمبر", "أكتوبر", "نوفمبر", "ديسمبر"]
QUARTERS_AR = ["الربع الأول", "الربع الثاني", "الربع الثالث", "الربع الرابع"]
HEAD = "ASK AI could not phrase a full answer. SCEAI's figures:"
HEAD_AR = "لم يتمكن ASK AI من صياغة إجابة كاملة. أرقام المجلس:"
MAX_VALUES = 6
_DATE = re.compile(r"^(\d{4})(?:-(\d{2}))?")


def figure(value: Any, decimals: int | None) -> str:
    """A value rounded half up to the catalogue's decimals (2 without them); whole numbers stay whole."""
    try:
        d = Decimal(str(value))
    except InvalidOperation:
        return str(value)
    if d == d.to_integral_value():
        return str(int(d))
    places = 2 if decimals is None else max(0, int(decimals))
    try:
        return format(d.quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP), "f")
    except InvalidOperation:
        return format(d, "f")


def period_label(period: Any, frequency: Any, period_type: Any = None, arabic: bool = False) -> str:
    """"2025-04-01" with frequency M → "April 2025", Q → "Q2 2025", A → "2025" (Arabic names in Arabic)."""
    m = _DATE.match(str(period or "").strip())
    if not m:
        return str(period or "")
    year, month = m.group(1), int(m.group(2) or 1)
    f = str(frequency or "").upper()[:1] or {"month": "M", "quarter": "Q", "year": "A"}.get(str(period_type or "").lower(), "")
    if f == "M":
        return f"{(MONTHS_AR if arabic else MONTHS)[month - 1]} {year}"
    if f == "Q":
        q = (month - 1) // 3
        return f"{QUARTERS_AR[q]} {year}" if arabic else f"Q{q + 1} {year}"
    if f == "A":
        return year
    return str(period)[:10]


def _unit(ind: Mapping[str, Any], arabic: bool) -> str:
    u = str((ind.get("unit_ar") if arabic else None) or ind.get("unit") or "").strip()
    return u


def _amount(value: Any, unit: str, decimals: int | None) -> str:
    f = figure(value, decimals)
    if not unit:
        return f
    return f"{f}{unit}" if unit == "%" else f"{f} {unit}"


def _decimals(ind: Mapping[str, Any]) -> int | None:
    try:
        return int(ind.get("decimals")) if ind.get("decimals") is not None else None
    except (TypeError, ValueError):
        return None


def _value_line(name: str, v: Mapping[str, Any], ind: Mapping[str, Any], arabic: bool) -> str:
    unit, dp = _unit(ind, arabic), _decimals(ind)
    when = period_label(v.get("period"), ind.get("frequency"), v.get("period_type"), arabic)
    extra = []
    if v.get("target") not in (None, ""):
        extra.append(("المستهدف " if arabic else "target ") + _amount(v["target"], unit, dp))
    if v.get("flag") == "needs review":
        extra.append("قيد المراجعة" if arabic else "needs review")
    tail = (" (" + ("؛ " if arabic else "; ").join(extra) + ")") if extra else ""
    return f"{name}: {_amount(v.get('value'), unit, dp)} {'في' if arabic else 'in'} {when}{tail}"


def _trend_line(name: str, ind: Mapping[str, Any], summary: Mapping[str, Any], arabic: bool) -> str | None:
    unit, dp = _unit(ind, arabic), _decimals(ind)
    first, last = summary.get("first"), summary.get("last")
    if not (isinstance(first, dict) and isinstance(last, dict)):
        return None
    freq = ind.get("frequency")

    def point(p: Mapping[str, Any]) -> str:
        return f"{_amount(p.get('value'), unit, dp)} {'في' if arabic else 'in'} {period_label(p.get('period'), freq, None, arabic)}"

    span = f"{name} {'من' if arabic else 'from'} {period_label(first.get('period'), freq, None, arabic)} {'إلى' if arabic else 'to'} {period_label(last.get('period'), freq, None, arabic)}"
    parts = [f"{point(first)}, {point(last)}"]
    high, low = summary.get("highest"), summary.get("lowest")
    if isinstance(high, dict) and isinstance(low, dict):
        parts.append(f"{'الأعلى' if arabic else 'highest'} {point(high)}, {'الأدنى' if arabic else 'lowest'} {point(low)}")
    return f"{span}: " + ("؛ " if arabic else "; ").join(parts) + "."


def candidates_of(facts: Mapping[str, Any] | None) -> list[str]:
    """The indicator names a "Did you mean?" step put into the facts (two or more), else []."""
    c = (facts or {}).get("candidates")
    names = [str(x).strip() for x in c if str(x).strip()] if isinstance(c, list) else []
    return names if len(names) >= 2 else []


def choice_line(names: list[str], arabic: bool) -> str:
    if arabic:
        return "هل تقصد: " + " أم ".join(names) + "؟"
    return "Did you mean " + ", ".join(names[:-1]) + f" or {names[-1]}?"


def render(facts: Mapping[str, Any] | None, language: str = "English") -> str | None:
    """The facts as plain sentences in the user's language ("Arabic" or "English"), or None when the facts
    hold no value to state and no not_found sentence."""
    if not facts:
        return None
    arabic = language == "Arabic"
    lines: list[str] = []
    for ind in facts.get("indicators") or []:
        if not isinstance(ind, dict):
            continue
        name = str(ind.get("name") or "").strip() or ("المؤشر" if arabic else "Indicator")
        values = [v for v in ind.get("values") or [] if isinstance(v, dict) and v.get("value") not in (None, "")]
        summary = ind.get("summary") if isinstance(ind.get("summary"), dict) else None
        if len(values) >= 2 and summary:
            line = _trend_line(name, ind, summary, arabic)
            if line:
                lines.append(line)
                continue
        for v in values[-MAX_VALUES:]:
            lines.append(_value_line(name, v, ind, arabic))
    nf = str(facts.get("not_found") or "").strip()
    choice = candidates_of(facts)
    if not lines and not nf:
        return None
    out = [HEAD_AR if arabic else HEAD] if lines else []
    out += lines
    if nf:
        out.append(nf)
    if choice:
        out.append(choice_line(choice, arabic))
    return "\n".join(out)
