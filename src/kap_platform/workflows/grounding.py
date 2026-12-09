"""How well a finished run's answer is grounded in what its steps found, in code (no model call).

Measured once, when a run succeeds (runner.Tick.end), and stored on the run (wf_run.grounding) for the console's
AI Confidence Hub: the Overview's rates, Answer Evidence's rows, and the run page.

  figures      the distinct figures the answer states (decide.numbers_in: years and dates included, periods like Q4 not)
  found        how many of them are in the question or in the earlier steps' results, exactly or rounded (decide._matches)
  unsupported  the figures that are not: a number the composer worked out or invented
  indicators   the facts' indicators the answer uses (named in it, or one of their values written in it)
  sourced      how many of those carry a source (the provenance SCEAI's observations give; the app prints it)
  unsourced    the names of the others
  score        found / figures (None when the answer states no figures)
  coverage     sourced / indicators (None when the answer uses no indicator)
  problems     plain sentences: unsupported figures, points written as %, a failed check, the fallback, the wrong language
  assessment   supported | partly | flagged | none
                 none      no figures and no facts: a greeting, a refusal, an answer about the service
                 flagged   an unsupported figure, a check failed, the fallback wrote the answer, or the wrong language
                 partly    every figure found, but an indicator without a source
                 supported every figure found and every indicator sourced
Pure: no I/O.
"""
from __future__ import annotations

from decimal import Decimal
from typing import Any, Mapping

from . import graph
from .decide import _matches, facts_in, numbers_in, percent_figures, point_sources

ASSESSMENTS = ("supported", "partly", "flagged", "none")


def _ind_figures(ind: Mapping[str, Any]) -> set[Decimal]:
    out: set[Decimal] = set()
    for v in ind.get("values") or []:
        if isinstance(v, dict):
            for key in ("value", "target", "yoy_pp", "yoy_pct", "prev_pp", "prev_pct"):
                for n in numbers_in(str(v.get(key) if v.get(key) is not None else "")):
                    out.add(Decimal(n))
    s = ind.get("summary") if isinstance(ind.get("summary"), dict) else {}
    for key in ("change", "change_pct"):
        for n in numbers_in(str(s.get(key) if s.get(key) is not None else "")):
            out.add(Decimal(n))
    for key in ("first", "last", "highest", "lowest"):
        x = s.get(key)
        if isinstance(x, dict) and x.get("value") is not None:
            for n in numbers_in(str(x["value"])):
                out.add(Decimal(n))
    return out


def used_indicators(answer: str, facts: list[dict[str, Any]], figures: list[str]) -> list[dict[str, Any]]:
    """The facts' indicators the answer uses: named in it (either language), or one of their values written in it.
    Each once, by name, from the newest facts (the later steps complete the data agent's: series, unit, source)."""
    low = (answer or "").lower()
    seen: set[str] = set()
    out: list[dict[str, Any]] = []
    for f in reversed(facts):
        for ind in f.get("indicators") or []:
            if not isinstance(ind, dict):
                continue
            name = str(ind.get("name") or ind.get("name_ar") or "").strip()
            if not name or name.lower() in seen:
                continue
            names = [str(ind.get(k) or "").strip().lower() for k in ("name", "name_ar")]
            named = any(n and n in low for n in names)
            vals = _ind_figures(ind)
            # a figure of this indicator written in the answer (years alone do not count: every indicator has them)
            quoted = any(_matches(fig, vals) for fig in figures if not (len(fig) == 4 and fig.isdigit()))
            if named or quoted:
                seen.add(name.lower())
                out.append(ind)
    return out


def assess(answer: str, request: str, evidence: str, outcome: Mapping[str, Any], message: str | None = None) -> dict[str, Any]:
    """The grounding record of a finished answer (see the module's docstring). `request` is the question (with the
    conversation so far when there is one), `evidence` the earlier steps' results without the answer's own text,
    `outcome` graph.outcome's record, `message` the user's message for the language rule."""
    answer = answer or ""
    figures = list(dict.fromkeys(numbers_in(answer)))
    sources = {Decimal(n) for n in numbers_in(request or "") + numbers_in(evidence or "")}
    unsupported = [f for f in figures if not _matches(f, sources)]
    facts = facts_in(evidence or "")
    used = used_indicators(answer, facts, figures)
    unsourced = [str(i.get("name") or i.get("name_ar")) for i in used if not str(i.get("source") or "").strip()]
    problems: list[str] = []
    if unsupported:
        problems.append("Figures not in the source data: " + ", ".join(unsupported[:10]))
    points, percent = point_sources(facts)
    if points:
        as_percent = [f for f in percent_figures(answer) if _matches(f, points) and not _matches(f, percent)]
        if as_percent:
            problems.append("Written with % but the source gives percentage points: " + ", ".join(as_percent[:10]))
    for c in outcome.get("checks") or []:
        if not c.get("passed"):
            problems.append(f"{c.get('label') or 'Check'} failed" + (f": {c['note']}" if c.get("note") else ""))
    if outcome.get("fallback"):
        problems.append("The fallback wrote the answer" + (": " + ", ".join(outcome.get("by") or []) if outcome.get("by") else ""))
    why_wrong = graph.wrong_language(message, answer) if message else None
    if why_wrong:
        problems.append(f"Not in the user's language ({why_wrong})")
    if unsourced:
        problems.append("No source for: " + ", ".join(unsourced[:10]))
    flagged = bool(unsupported) or any(not c.get("passed") for c in outcome.get("checks") or []) or bool(outcome.get("fallback")) or bool(why_wrong)
    if flagged:
        assessment = "flagged"
    elif not figures and not facts:
        assessment = "none"
    elif unsourced:
        assessment = "partly"
    else:
        assessment = "supported"
    return {
        "figures": len(figures),
        "found": len(figures) - len(unsupported),
        "unsupported": unsupported[:20],
        "indicators": len(used),
        "sourced": len(used) - len(unsourced),
        "unsourced": unsourced[:20],
        "score": None if not figures else round((len(figures) - len(unsupported)) / len(figures), 3),
        "coverage": None if not used else round((len(used) - len(unsourced)) / len(used), 3),
        "problems": problems,
        "assessment": assessment,
    }
