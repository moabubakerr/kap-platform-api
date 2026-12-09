"""The "Did you mean?" tool step (indicator_choice): when find_indicator returned several indicators the
question could equally mean, the facts get "candidates" and the composer asks the user which one.

Ask AI v2's resolver asked "Did you mean Real GDP or Nominal GDP?" when two matches scored alike. KAP's data
agent picks one silently, and its job cannot stop to ask (KAP fails a reply that used no value tool). So
the agent answers for its pick, and this step reads find_indicator's results from the job's trace and
decides, in code, whether another indicator fitted the question just as well:

  the two names share a word the question uses ("GDP"), each has at most one word the other lacks
  ("Real" / "Nominal"), and the question uses none of those words.

"Non-Hydrocarbon Real GDP" (two extra words) or "Debt to GDP Ratio" are not offered for "GDP". An Arabic
question is compared with the indicators' Arabic names when find_indicator gives them; without them nothing
is offered (no guess). Pure: no I/O; the runner reads the trace.

Never offered (9 Dec 2026, "Did you mean Inflation or Inflation (Singapore)?" on the stand): a country
benchmark of the same indicator (its id ends in the country instead of ".overall", or its name is the other
name plus a bracketed country), and catalogue leftovers named Demo, Test, Benchmark, Archived, Dataset…
"""
from __future__ import annotations

import json
import re
from typing import Any, Mapping

TOOL = "indicator_choice"
MAX_CANDIDATES = 4
STOP = {"the", "of", "to", "a", "an", "in", "and", "at", "on", "for", "as", "per", "by"}
STOP_AR = {"في", "من", "إلى", "على", "عن", "مع", "أو", "ما", "هو", "هي", "كم", "كان"}
_LATIN = re.compile(r"[a-z0-9]+")
_ARABIC = re.compile(r"[ء-يٱ-ۓ]+")  # letters only: not ؟ ، or the digits
_CMS = re.compile(r"^(cms\.[0-9a-f]{32})\.", re.IGNORECASE)
_SERIES = re.compile(r"^[a-z0-9_]+\.[^.]+\.[amq]\.([a-z0-9_]+)$", re.IGNORECASE)  # <source>.<indicator>.<freq>.<dimension>
_BRACKETED = re.compile(r"\s*\([^()]*\)\s*$")
# names that are not indicators to offer: a demo or test entry, a benchmark line, an archived or deleted one
JUNK = {"demo", "test", "test1", "benchmark", "archived", "archive", "delete", "deleted", "dataset", "datasets", "old", "copy"}


def tokens(text: Any) -> set[str]:
    return {t for t in _LATIN.findall(str(text or "").lower()) if t not in STOP}


def tokens_ar(text: Any) -> set[str]:
    out = set()
    for t in _ARABIC.findall(str(text or "")):
        t = t.removeprefix("و").removeprefix("ال")
        if t and t not in STOP_AR:
            out.add(t)
    return out


def _rows(output: Any) -> list[Mapping[str, Any]]:
    """find_indicator's rows, whether the tool returned a list or wrapped it."""
    if isinstance(output, str):
        try:
            output = json.loads(output)
        except ValueError:
            return []
    if isinstance(output, dict):
        for k in ("results", "items", "indicators", "matches", "data"):
            if isinstance(output.get(k), list):
                output = output[k]
                break
        else:
            return []
    return [r for r in output if isinstance(r, dict)] if isinstance(output, list) else []


def found_indicators(tools: list[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The distinct indicators find_indicator returned in a job ({name, name_ar, key}), in order: the same
    indicator at several frequencies counts once."""
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for t in tools:
        if t.get("tool") != "find_indicator":
            continue
        for r in _rows(t.get("output")):
            name = str(r.get("name_en") or r.get("name") or "").strip()
            if not name or name.lower() in seen:
                continue
            seen.add(name.lower())
            ext = str(r.get("external_id") or "")
            m = _CMS.match(ext)
            out.append({"name": name, "name_ar": str(r.get("name_ar") or "").strip(), "key": m.group(1).lower() if m else None,
                        "country": is_benchmark(ext, str(r.get("dimension") or r.get("country") or r.get("country_en") or ""))})
    return out


def is_benchmark(external_id: str, dimension: str = "") -> bool:
    """A country benchmark series (ids end in the country; Qatar's own series end in ".overall")."""
    if dimension.strip() and dimension.strip().lower() not in ("overall", "qatar"):
        return True
    m = _SERIES.match(external_id.strip())
    return bool(m) and m.group(1).lower() != "overall"


def offerable(f: Mapping[str, Any], others: list[Mapping[str, Any]]) -> bool:
    """Whether an indicator may be offered as a candidate: not a country benchmark, not a catalogue leftover,
    and not another indicator's name plus a bracketed country or dimension."""
    if f.get("country") or tokens(f["name"]) & JUNK:
        return False
    base = _BRACKETED.sub("", f["name"]).strip().lower()
    return not (base != f["name"].strip().lower() and any(o is not f and o["name"].strip().lower() == base for o in others))


def chosen(facts: Mapping[str, Any], found: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The found indicators the data agent answered with (by KAP id, else by name)."""
    out = []
    for ind in facts.get("indicators") or []:
        if not isinstance(ind, dict):
            continue
        series = ind.get("series") if isinstance(ind.get("series"), dict) else {}
        m = _CMS.match(str(ind.get("external_id") or series.get("external_id") or ""))
        key, name = (m.group(1).lower() if m else None), str(ind.get("name") or "").strip().lower()
        hit = next((f for f in found if (key and f["key"] == key) or (name and f["name"].lower() == name)), None)
        if hit and hit not in out:
            out.append(hit)
    return out


def alike(question: str, a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """Whether the question fits indicator b as well as a (see the module's rule)."""
    for q, ta, tb in ((tokens(question), tokens(a["name"]), tokens(b["name"])),
                      (tokens_ar(question), tokens_ar(a.get("name_ar")), tokens_ar(b.get("name_ar")))):
        shared = ta & tb
        if not (q and shared & q):  # the question names neither in this language
            continue
        diff = (ta - tb) | (tb - ta)
        return len(ta - tb) <= 1 and len(tb - ta) <= 1 and not (diff & q)
    return False


def apply(facts: Mapping[str, Any], tools: list[Mapping[str, Any]], question: str) -> tuple[dict[str, Any], list[str]]:
    """(the facts, with "candidates" when the question could mean other indicators too; the candidate names).
    The data agent's pick comes first; the composer answers for it and asks about the others."""
    found = found_indicators(tools)
    picks = chosen(facts, found)
    names: list[str] = []
    for p in picks:
        others = [f["name"] for f in found if f is not p and f not in picks and offerable(f, found) and alike(question, p, f)]
        if others:
            names += [p["name"]] + others
    names = list(dict.fromkeys(names))[:MAX_CANDIDATES]
    out = json.loads(json.dumps(facts))
    if len(names) >= 2:
        out["candidates"] = names
    else:
        out.pop("candidates", None)
    return out, names if len(names) >= 2 else []
