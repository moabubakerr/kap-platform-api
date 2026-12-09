"""What each platform step does, for the console's Tools page (GET /api/t/{tid}/platform-tools).

The platform runs these steps itself (graph.PLATFORM_TOOLS): no KAP job, and no model call except the
question rewrite. Each entry says what the step reads, what it adds, and which settings the designer offers;
`used_by` says in which workflow versions a step appears. The code is in the module named by `module`.
"""
from __future__ import annotations

from typing import Any, Iterable, Mapping

from . import graph

DOCS: dict[str, dict[str, Any]] = {
    "rewrite_question": {
        "label": graph.PLATFORM_TOOLS["rewrite_question"],
        "kind": "AI",
        "module": "workflows/decide.py (rewrite_question)",
        "what": "Reads the conversation so far and turns a follow-up into a standalone question for every later step.",
        "how": ("\"What about 2024?\" after a question on the economy becomes \"How was Qatar's economy in 2024?\". One model call, "
                "only when the run has earlier turns; a first question, or one that already stands alone, passes on unchanged. "
                "The rewritten question is stored with the run and shown on the step."),
        "reads": ["The current message", "The conversation so far (the run's context)"],
        "produces": ["The standalone question (the run's \"question\"), used by the router and every later step"],
        "settings": [],
    },
    "indicator_series": {
        "label": graph.PLATFORM_TOOLS["indicator_series"],
        "kind": "rule",
        "module": "workflows/series.py",
        "what": "Reads every value of an indicator over the asked range from KAP's observations and computes the summary of the trend in code.",
        "how": ("KAP's value tools refuse a period the user did not write, so the data agent names the indicator and the range "
                "(\"series\": external_id, from, to, last_years) and this step fetches the whole series in one call. It adds the values, "
                "first and last, highest and lowest, the change and the direction to the facts. A \"latest\" value is read again at the "
                "finest frequency that has data (a quarter rather than a year). Indicators without a series request pass on unchanged."),
        "reads": ["The data agent's facts (JSON)", "KAP indicator observations of the collection"],
        "produces": ["The facts with the series' values and a computed summary (first, last, highest, lowest, change, change_pct)"],
        "settings": [
            {"k": "collection", "label": "Collection", "hint": "The KAP collection that holds the indicators", "default": "askai_indicators"},
            {"k": "max", "label": "Values", "hint": "The newest values kept of a long series (the chart and the composer need no more)", "default": "40"},
        ],
    },
    "indicator_details": {
        "label": graph.PLATFORM_TOOLS["indicator_details"],
        "kind": "rule",
        "module": "workflows/details.py",
        "what": "Completes the facts from SCEAI's catalogue: the unit with its scale, decimals, the English and Arabic definitions, and the provenance.",
        "how": ("KAP's registry keeps a bare unit (\"QAR\") and no definition. SCEAI's catalogue (indicator_details in the scai_indicators database, "
                "read through the platform's PostgreSQL source) has the display format (billions), the unit in both languages and the official "
                "definitions; the step adds them so the composer writes \"185.17 Bn QAR\" and quotes SCEAI's definition. For a question about growth "
                "or a change it also attaches SCEAI's published year-on-year and previous-period changes. Never a reason to fail: without the "
                "catalogue the facts pass on unchanged."),
        "reads": ["The facts of the earlier steps", "The catalogue through the platform's PostgreSQL source"],
        "produces": ["The facts with unit, unit_ar, decimals, definition, definition_ar, source, and published changes when asked"],
        "settings": [
            {"k": "source", "label": "Catalogue source", "hint": "The platform's PostgreSQL source of SCEAI's catalogue", "default": "scai_indicators"},
        ],
    },
    "economy_overview": {
        "label": graph.PLATFORM_TOOLS["economy_overview"],
        "kind": "rule",
        "module": "workflows/overview.py",
        "what": "Reads SCEAI's headline indicators, each with its latest value and its change from the previous period, for \"How is Qatar's economy doing?\".",
        "how": ("The names are looked up in SCEAI's catalogue, each series is read from KAP's observations at the finest frequency it has, "
                "and the latest change is computed here. A year or quarter named in the question selects that period. No KAP job and no model call."),
        "reads": ["The question (for a period)", "The catalogue", "KAP indicator observations"],
        "produces": ["Facts with one entry per headline indicator (latest value, period, change), for the composer"],
        "settings": [
            {"k": "source", "label": "Catalogue source", "hint": "The platform's PostgreSQL source of SCEAI's catalogue", "default": "scai_indicators"},
            {"k": "collection", "label": "Collection", "hint": "The KAP collection that holds the indicators", "default": "askai_indicators"},
            {"k": "names", "label": "Indicators", "hint": "The headline indicators, \" | \" between names", "default": "Real GDP | Non-Hydrocarbon Real GDP | Inflation | …"},
        ],
    },
    "indicator_choice": {
        "label": graph.PLATFORM_TOOLS["indicator_choice"],
        "kind": "rule",
        "module": "workflows/choice.py",
        "what": "Decides, from find_indicator's results in the data agent's trace, whether the question could equally mean another indicator; if so the composer asks which.",
        "how": ("Two names are alike when they share a word the question uses and each has at most one word the other lacks (Real GDP / Nominal GDP). "
                "Country benchmarks and catalogue leftovers (Demo, Test…) are never offered. Not in the Ask AI workflows since 9 Dec 2026; "
                "available in the designer."),
        "reads": ["The facts", "The data agent's KAP trace (find_indicator results)"],
        "produces": ["The facts with \"candidates\" when the question is ambiguous; unchanged otherwise"],
        "settings": [
            {"k": "wait", "label": "Trace wait", "hint": "How long to wait for the data agent's trace", "default": "8 s"},
        ],
    },
}


def used_by(workflows: Iterable[Mapping[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """For each platform tool, the workflows whose newest version (published first) has a step running it."""
    out: dict[str, list[dict[str, Any]]] = {k: [] for k in DOCS}
    for w in workflows:
        doc = w.get("doc") or {}
        vers = doc.get("vers") or []
        ver = next((v for v in vers if v.get("st") == "Published"), vers[0] if vers else None)
        if not ver:
            continue
        for n in graph.nodes_of(ver.get("cfg") or {}):
            tool = graph.platform_tool(n)
            if tool in out:
                out[tool].append({"workflow": w.get("id"), "name": doc.get("n") or w.get("id"), "version": ver.get("v"), "step": n[0], "label": graph.label_of(n)})
    return out


# steps that still run but are not listed on the Tools page ("Did you mean?" left the Ask AI workflows on 9 Dec 2026)
HIDDEN = {"indicator_choice"}


def listing(workflows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The items of GET /platform-tools, in the order of graph.PLATFORM_TOOLS, without the hidden ones."""
    uses = used_by(workflows)
    return [{"id": k, **DOCS[k], "used_by": uses.get(k, [])} for k in graph.PLATFORM_TOOLS if k in DOCS and k not in HIDDEN]
