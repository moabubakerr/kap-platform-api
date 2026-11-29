"""Ranking and filtering for search indexes. Pure (numpy for vectors).

- Tokens: case-folded words of letters and digits; Arabic is normalised (alef forms → ا, ة → ه,
  ى → ي, no diacritics or tatweel) and Arabic-Indic digits become 0–9. English plurals are reduced
  ("hospitals" → hospital, "facilities" → facility). Very common English words are ignored.
- Keyword score: BM25 (k1 1.2, b 0.75).
- Meaning score: cosine of normalised vectors.
- Hybrid: reciprocal rank fusion of the two rankings (k = 60), the method Azure AI Search uses.
- Filters: = != in > >= < <= between contains, on filterable fields; numbers compare as numbers,
  dates as ISO text, text case-insensitively.
"""
from __future__ import annotations

import math
import re
import unicodedata
from collections import Counter, defaultdict
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Iterable, Mapping, Sequence

import numpy as np

_AR_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹", "0123456789" * 2)
_AR_LETTERS = str.maketrans({"أ": "ا", "إ": "ا", "آ": "ا", "ٱ": "ا", "ة": "ه", "ى": "ي", "ـ": None})
_AR_MARKS = re.compile(r"[ً-ٰٟ]")
_WORD = re.compile(r"[0-9a-zء-ي]+")
STOP = frozenset("a an and are as at be by for from has have how in is it its of on or that the this to was were what when where which who why with does do did".split())

OPS = ("=", "!=", "in", ">", ">=", "<", "<=", "between", "contains")


def tokens(text: str) -> list[str]:
    s = unicodedata.normalize("NFKC", text or "").casefold().translate(_AR_DIGITS).translate(_AR_LETTERS)
    s = _AR_MARKS.sub("", s)
    out = []
    for w in _WORD.findall(s):
        if w in STOP:
            continue
        if w.isascii() and w.isalpha():
            if len(w) > 4 and w.endswith("ies"):
                w = w[:-3] + "y"  # facilities → facility
            elif len(w) > 3 and w.endswith("s") and not w.endswith(("ss", "us", "is")):
                w = w[:-1]  # hospitals → hospital, centres → centre
        out.append(w)
    return out


class Bm25:
    def __init__(self, texts: Sequence[str], k1: float = 1.2, b: float = 0.75):
        self.k1, self.b = k1, b
        self.tf: list[Counter[str]] = [Counter(tokens(t)) for t in texts]
        self.len = [sum(c.values()) for c in self.tf]
        self.avg = (sum(self.len) / len(self.len)) if self.len else 0.0
        df: Counter[str] = Counter()
        self.postings: dict[str, list[int]] = defaultdict(list)
        for i, c in enumerate(self.tf):
            for w in c:
                df[w] += 1
                self.postings[w].append(i)
        n = len(self.tf)
        self.idf = {w: math.log(1 + (n - d + 0.5) / (d + 0.5)) for w, d in df.items()}

    def scores(self, query: str) -> dict[int, float]:
        out: dict[int, float] = defaultdict(float)
        for w in set(tokens(query)):
            idf = self.idf.get(w)
            if idf is None:
                continue
            for i in self.postings[w]:
                f = self.tf[i][w]
                norm = 1 - self.b + self.b * (self.len[i] / self.avg if self.avg else 1)
                out[i] += idf * f * (self.k1 + 1) / (f + self.k1 * norm)
        return dict(out)


def to_vector(blob: bytes | None) -> np.ndarray | None:
    return None if not blob else np.frombuffer(blob, dtype=np.float32)


def normalise(v: Sequence[float]) -> np.ndarray:
    a = np.asarray(v, dtype=np.float32)
    n = float(np.linalg.norm(a))
    return a / n if n else a


def cosine(matrix: np.ndarray, q: np.ndarray) -> np.ndarray:
    """Scores of normalised rows against a normalised query."""
    return matrix @ q


def rrf(rankings: Iterable[Sequence[int]], k: int = 60) -> list[tuple[int, float]]:
    fused: dict[int, float] = defaultdict(float)
    for ranking in rankings:
        for pos, i in enumerate(ranking):
            fused[i] += 1.0 / (k + pos + 1)
    return sorted(fused.items(), key=lambda x: (-x[1], x[0]))


# ---------------------------------------------------------------- filters
class FilterError(ValueError):
    pass


def _num(v: Any) -> float | None:
    if v is None or isinstance(v, bool):
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _cmp_value(v: Any, kind: str) -> Any:
    if v is None:
        return None
    if kind == "number":
        return _num(v)
    if kind == "date":
        if isinstance(v, (date, datetime)):
            return v.isoformat()
        return str(v)
    if kind == "bool":
        if isinstance(v, bool):
            return v
        return str(v).strip().lower() in ("true", "yes", "1")
    return str(v).strip().casefold()


def check_filters(filters: Any, kinds: Mapping[str, str]) -> list[dict[str, Any]]:
    """Validate an agent's filters against the filterable fields ({name: kind}); raise FilterError with a plain message."""
    if filters in (None, [], {}):
        return []
    if isinstance(filters, Mapping):  # {"governorate": "Southern Governorate"} → equality filters
        filters = [{"field": k, "op": "=", "value": v} for k, v in filters.items()]
    if not isinstance(filters, list):
        raise FilterError("filters must be a list of {field, op, value}")
    out = []
    for f in filters:
        if not isinstance(f, Mapping):
            raise FilterError("each filter must be an object {field, op, value}")
        field, op, value = f.get("field"), f.get("op", "="), f.get("value")
        if field not in kinds:
            raise FilterError(f"unknown filter field {field!r}; filterable fields: {', '.join(sorted(kinds)) or 'none'}")
        if op not in OPS:
            raise FilterError(f"unknown operator {op!r}; use one of {', '.join(OPS)}")
        kind = kinds[field]
        if op in ("in", "between"):
            if not isinstance(value, list) or not value or (op == "between" and len(value) != 2):
                raise FilterError(f"{op} needs a list of values" + (" [from, to]" if op == "between" else ""))
            vals = [_cmp_value(x, kind) for x in value]
        else:
            vals = [_cmp_value(value, kind)]
        if kind == "number" and any(v is None for v in vals):
            raise FilterError(f"{field} is a number; give numbers")
        if op in (">", ">=", "<", "<=", "between") and kind in ("text", "bool"):
            raise FilterError(f"{op} works on numbers and dates, and {field} is {kind}")
        out.append({"field": field, "op": op, "values": vals, "kind": kind})
    return out


def matches(doc: Mapping[str, Any], filters: Sequence[Mapping[str, Any]]) -> bool:
    for f in filters:
        v = _cmp_value(doc.get(f["field"]), f["kind"])
        vals, op = f["values"], f["op"]
        if v is None:
            if op == "!=":
                continue
            return False
        if op == "=" and v != vals[0]:
            return False
        if op == "!=" and v == vals[0]:
            return False
        if op == "in" and v not in vals:
            return False
        if op == "contains" and str(vals[0]) not in str(v):
            return False
        try:
            if op == ">" and not v > vals[0]:
                return False
            if op == ">=" and not v >= vals[0]:
                return False
            if op == "<" and not v < vals[0]:
                return False
            if op == "<=" and not v <= vals[0]:
                return False
            if op == "between" and not (vals[0] <= v <= vals[1]):
                return False
        except TypeError:
            return False
    return True


def jsonable(v: Any) -> Any:
    if isinstance(v, Decimal):
        return int(v) if v == v.to_integral_value() and abs(v) < 10**15 else float(v)
    if isinstance(v, (date, datetime)):
        return v.isoformat()
    if isinstance(v, (bytes, memoryview)):
        return None
    return v
