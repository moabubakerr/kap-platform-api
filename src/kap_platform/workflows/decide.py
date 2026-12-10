"""Steps the platform decides itself (no KAP agent): a router whose paths are chosen by
the model, and validator checks — "Numbers match the source data" in code (every figure
traced to the question or the earlier results), the others by the model. Each returns a
result the runner stores; a model failure is a step failure with the reason.
"""
from __future__ import annotations

import json
import re
from decimal import ROUND_DOWN, ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

from .graph import CHECKS

_OBJECT = re.compile(r"\{.*\}", re.DOTALL)
EVIDENCE_MAX = 8000


def _json(text: str) -> dict[str, Any]:
    m = _OBJECT.search(text or "")
    if not m:
        raise ValueError("the model did not reply with JSON")
    data = json.loads(m.group(0))
    if not isinstance(data, dict):
        raise ValueError("the model did not reply with a JSON object")
    return data


async def rewrite_question(model: Any, context: str, message: str) -> str:
    """The current message as one standalone question, with what it refers to in the conversation filled in
    ("what about 2024?" after an economy overview → "How was Qatar's economy in 2024?"). Same language."""
    messages = [
        {"role": "system", "content": "You rewrite the user's current message as one standalone question that can be understood without the "
                                      "conversation: fill in what it refers to (the indicator, the period, the topic) from the earlier turns. "
                                      "Keep the user's language and wording otherwise; add no facts, figures or periods the user did not mean. "
                                      "A request for a chart, graph, diagram or table (\"give me a chart\", \"show a diagram of how it changed\") "
                                      "is about the indicator and periods just discussed: name them (\"Give me a chart of Real GDP in 2024 and 2025\"). "
                                      "If the message is already standalone, or is a greeting or thanks, return it unchanged. "
                                      "Reply with the question only."},
        {"role": "user", "content": f"CONVERSATION SO FAR:\n{context}\n\nCURRENT MESSAGE:\n{message}"},
    ]
    text = (await model.complete(messages, 120)).strip().strip('"').strip()
    return text.splitlines()[0].strip() if text else message


def examples_of(setting: Any, options: list[tuple[str, str]]) -> list[tuple[str, int]]:
    """Router examples: lines "question => target node id" → (question, path number); unknown targets dropped."""
    index = {target: i + 1 for i, (target, _) in enumerate(options)}
    out = []
    for line in str(setting or "").splitlines():
        q, sep, target = line.rpartition("=>")
        if sep and q.strip() and target.strip() in index:
            out.append((q.strip(), index[target.strip()]))
    return out


async def route_by_model(model: Any, request: str, options: list[tuple[str, str]], examples: list[tuple[str, int]] | None = None) -> tuple[str, str]:
    """(target node id, reason). Options: (target, condition); examples: (question, path number)."""
    listing = "\n".join(f"{i + 1}. {cond}" for i, (_, cond) in enumerate(options))
    if examples:
        listing += "\n\nEXAMPLES (question → path):\n" + "\n".join(f"- {q} → {n}" for q, n in examples)
    # the reason comes first: written before the number, it makes the model weigh the paths (with
    # {"route", "reason": "short"} it copied "short" and picked a path without reading the request)
    messages = [
        {"role": "system", "content": "You route a request to exactly one path. Read the current request (earlier turns are only context), "
                                      "say in one sentence what it asks for, then choose the path whose description fits it best. Reply with "
                                      'one JSON object only: {"reason": "<one sentence: what the request asks for>", "route": <the path\'s number>}.'},
        {"role": "user", "content": f"REQUEST:\n{request}\n\nPATHS (when to take each):\n{listing}"},
    ]
    data = _json(await model.complete(messages, 200))
    try:
        i = int(data.get("route")) - 1
    except (TypeError, ValueError):
        raise ValueError("the model gave no route number") from None
    if not 0 <= i < len(options):
        raise ValueError(f"the model chose route {i + 1}, which does not exist")
    return options[i][0], str(data.get("reason") or "").strip()[:300]


NUMBERS_CHECK = "Numbers match the source data"
_ARABIC = str.maketrans("٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹٫٬", "01234567890123456789.,")
_GROUP = re.compile(r"(?<=\d),(?=\d{3}(?!\d))")  # 1,569,344 → 1569344
_PERIOD = re.compile(r"(?<![A-Za-z0-9])[QH][1-4](?![0-9])", re.IGNORECASE)  # Q4 2025, 2025-Q4, H1
_NUMBER = re.compile(r"\d+(?:\.\d+)?")


def numbers_in(text: str) -> list[str]:
    """The figures in a text as plain digit strings (no grouping, no sign): years and dates included."""
    t = _PERIOD.sub(" ", _GROUP.sub("", (text or "").translate(_ARABIC)))
    return _NUMBER.findall(t)


def _matches(figure: str, sources: set[Decimal]) -> bool:
    """A figure matches a source value written in full, rounded to the figure's decimals, or cut off there
    (715.866 written 715.86: the source's own digits, a rounding slip, not an invented number)."""
    a = Decimal(figure)
    step = Decimal(1).scaleb(a.as_tuple().exponent)
    for e in sources:
        try:
            if e == a or e.quantize(step, rounding=ROUND_HALF_UP) == a or e.quantize(step, rounding=ROUND_DOWN) == a:
                return True
        except InvalidOperation:  # a digit run too long to round (an id, not a figure)
            continue
    return False


_PERCENT_SIGN = re.compile(r"(\d+(?:\.\d+)?)\s*(?:%|٪|percent\b|per cent\b|بالمائة|بالمئة|في المئة|في المائة)", re.IGNORECASE)
_DECODER = json.JSONDecoder()


def percent_figures(text: str) -> list[str]:
    """The figures a text writes with a per-cent sign or word ("4.17%", "٤٫١٧٪", "2.9 percent")."""
    t = _GROUP.sub("", (text or "").translate(_ARABIC))
    return list(dict.fromkeys(m.group(1) for m in _PERCENT_SIGN.finditer(t)))


def facts_in(evidence: str) -> list[dict[str, Any]]:
    """Every facts payload ({"indicators": [...]}) in the evidence text."""
    out, i, text = [], 0, evidence or ""
    while True:
        i = text.find("{", i)
        if i < 0:
            return out
        try:
            obj, end = _DECODER.raw_decode(text, i)
        except ValueError:
            i += 1
            continue
        if isinstance(obj, dict) and isinstance(obj.get("indicators"), list):
            out.append(obj)
        i = end


def _decimal(v: Any) -> Decimal | None:
    try:
        return Decimal(str(v)) if v not in (None, "") and not isinstance(v, bool) else None
    except InvalidOperation:
        return None


def point_sources(facts: list[dict[str, Any]]) -> tuple[set[Decimal], set[Decimal]]:
    """(figures in percentage points, figures in per cent) in the facts: a value's yoy_pp / prev_pp and the
    change of an indicator in % are points; a %-indicator's values, yoy_pct / prev_pct and change_pct are per cent."""
    points: set[Decimal] = set()
    percent: set[Decimal] = set()
    for f in facts:
        for ind in f.get("indicators") or []:
            if not isinstance(ind, dict):
                continue
            rate = str(ind.get("unit") or "").strip() == "%"
            for v in ind.get("values") or []:
                if not isinstance(v, dict):
                    continue
                for key, into in (("yoy_pp", points), ("prev_pp", points), ("yoy_pct", percent), ("prev_pct", percent)):
                    d = _decimal(v.get(key))
                    if d is not None:
                        into.add(d)
                if rate:
                    for key in ("value", "target"):
                        d = _decimal(v.get(key))
                        if d is not None:
                            percent.add(d)
            s = ind.get("summary") if isinstance(ind.get("summary"), dict) else {}
            d = _decimal(s.get("change_pct"))
            if d is not None:
                percent.add(d)
            if rate:
                d = _decimal(s.get("change"))
                if d is not None:
                    points.add(d)
                for key in ("first", "last", "highest", "lowest"):
                    d = _decimal((s.get(key) or {}).get("value")) if isinstance(s.get(key), dict) else None
                    if d is not None:
                        percent.add(d)
    return points, percent


def check_numbers(answer: str, request: str, evidence: str) -> tuple[bool, str]:
    """(passed, reason) for "Numbers match the source data", without a model: every figure in the answer
    must be in the question or in the earlier steps' results (exactly, or rounded to the figure's decimals),
    and a figure the facts give in percentage points must not be written with a % sign (Ask AI v2's
    verifier had the same rule: "rose 0.5%" for a rate that rose 0.5 points is a different claim)."""
    figures = list(dict.fromkeys(numbers_in(answer)))
    if not figures:
        return True, "the answer states no figures"
    sources = {Decimal(n) for n in numbers_in(request) + numbers_in(evidence)}
    wrong = [f for f in figures if not _matches(f, sources)]
    if wrong:
        return False, "not in the source data: " + ", ".join(wrong[:10])
    points, percent = point_sources(facts_in(evidence))
    if points:
        as_percent = [f for f in percent_figures(answer) if _matches(f, points) and not _matches(f, percent)]
        if as_percent:
            return False, "written with % but the source gives it in percentage points: " + ", ".join(as_percent[:10])
    return True, f"all {len(figures)} figures match the source data"


async def check_answer(model: Any, check: str, request: str, answer: str, evidence: str) -> tuple[bool, str]:
    """(passed, reason) for a validator step."""
    rule = CHECKS.get(check, check)
    messages = [
        {"role": "system", "content": 'You check an answer against one rule. Be strict. Reply with one JSON object only: {"pass": true or false, "reason": "short, plain words"}.'},
        {"role": "user", "content": f"RULE:\n{rule}\n\nREQUEST:\n{request}\n\nRESULTS OF EARLIER STEPS (evidence):\n{(evidence or '(none)')[:EVIDENCE_MAX]}\n\nANSWER TO CHECK:\n{answer}"},
    ]
    data = _json(await model.complete(messages, 300))
    ok = data.get("pass")
    if not isinstance(ok, bool):
        ok = str(ok).strip().lower() in ("true", "yes", "pass", "1")
    return ok, str(data.get("reason") or "").strip()[:500]
