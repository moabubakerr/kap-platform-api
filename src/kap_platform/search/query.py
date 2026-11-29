"""One search over an index: used by the REST route (console "Try a search") and by the MCP tool."""
from __future__ import annotations

from typing import Any, Mapping

from ..config import Settings
from . import engine, rank, runner
from .embed import EmbedError


async def run_search(pool: Any, settings: Settings, index: Mapping[str, Any], query: str | None, filters: Any, top: int = 5) -> dict[str, Any]:
    """Raises rank.FilterError for filters the index does not allow."""
    st = runner.SERVICES.store(pool)
    checked = rank.check_filters(filters, engine.filter_kinds(index))
    L = await engine.CACHE.get(st, index)
    qvec = None
    if (query or "").strip() and L.matrix is not None:
        emb = runner.SERVICES.embedder(settings)
        try:
            if emb.enabled:
                qvec = (await emb.embed([query]))[0]
        except EmbedError:
            qvec = None  # keyword search still answers
        finally:
            await emb.aclose()
    return engine.search(index, L, query, checked, top, qvec)


def describe(index: Mapping[str, Any], L: engine.Loaded | None = None, max_values: int = 12) -> dict[str, Any]:
    """What an agent needs to use an index: its fields, which can be filtered, and the values of short text filters."""
    out_fields = []
    for f in index["fields"]:
        item: dict[str, Any] = {"name": f["name"], "label": f.get("label") or f["name"], "type": f.get("kind", "text"),
                                "searchable": bool(f.get("searchable")), "filterable": bool(f.get("filterable"))}
        if L is not None and f.get("filterable") and f.get("kind", "text") in ("text", "bool"):
            vals = sorted({str(x[f["name"]]) for x in L.fields if x.get(f["name"]) not in (None, "")})
            if 0 < len(vals) <= max_values:
                item["values"] = vals
        out_fields.append(item)
    return {"index": index["name"], "description": index.get("description") or "", "rows": index.get("doc_count", 0), "fields": out_fields}
