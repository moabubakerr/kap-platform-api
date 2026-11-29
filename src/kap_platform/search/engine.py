"""Search over one index, in memory. An index is loaded from search_doc once per version and kept
in the API process (`CACHE`); a build that changes the index bumps its version.

search(query, filters, top):
  - filters narrow the rows first (filterable fields only)
  - with a query: BM25 keyword ranking and, when the index has vectors and an embedder is available,
    cosine ranking of the query's embedding; fused by reciprocal rank fusion
  - without a query: the filtered rows in key order
Each result: key, score, how it matched (keywords / meaning / filter), and the retrievable fields.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Sequence

import numpy as np

from . import rank

CANDIDATES = 50
TOP_MAX = 20


@dataclass
class Loaded:
    version: int
    keys: list[str]
    fields: list[dict[str, Any]]
    bm25: rank.Bm25
    vec_rows: list[int]  # doc positions that have a vector, in matrix order
    matrix: np.ndarray | None


def load(version: int, docs: Sequence[Mapping[str, Any]]) -> Loaded:
    keys = [d["doc_key"] for d in docs]
    vec_rows, vecs = [], []
    for i, d in enumerate(docs):
        v = rank.to_vector(d.get("vector"))
        if v is not None:
            vec_rows.append(i)
            vecs.append(v)
    matrix = np.vstack(vecs) if vecs and len({v.shape for v in vecs}) == 1 else None
    return Loaded(version, keys, [dict(d["fields"]) for d in docs], rank.Bm25([d["text"] for d in docs]), vec_rows if matrix is not None else [], matrix)


class Cache:
    def __init__(self):
        self._by_index: dict[str, Loaded] = {}

    async def get(self, store: Any, index: Mapping[str, Any]) -> Loaded:
        cur = self._by_index.get(index["id"])
        if cur is None or cur.version != index["version"]:
            cur = load(index["version"], await store.all_docs(index["id"]))
            self._by_index[index["id"]] = cur
        return cur

    def drop(self, index_id: str) -> None:
        self._by_index.pop(index_id, None)


CACHE = Cache()


def filter_kinds(index: Mapping[str, Any]) -> dict[str, str]:
    return {f["name"]: f.get("kind", "text") for f in index["fields"] if f.get("filterable")}


def retrievable(index: Mapping[str, Any]) -> list[str]:
    return [f["name"] for f in index["fields"] if f.get("retrievable")]


def search(index: Mapping[str, Any], L: Loaded, query: str | None, filters: Sequence[Mapping[str, Any]], top: int, qvec: np.ndarray | None) -> dict[str, Any]:
    """`filters` must come from rank.check_filters."""
    top = max(1, min(int(top or 5), TOP_MAX))
    allowed = [i for i, f in enumerate(L.fields) if rank.matches(f, filters)] if filters else list(range(len(L.keys)))
    allowed_set = set(allowed)
    q = (query or "").strip()
    how: dict[int, list[str]] = {}
    if not q:
        ranked = [(i, 1.0) for i in allowed[:top]]
        for i, _ in ranked:
            how[i] = ["filter"]
        matched = len(allowed)
    else:
        kw = sorted(((i, s) for i, s in L.bm25.scores(q).items() if i in allowed_set), key=lambda x: (-x[1], x[0]))[:CANDIDATES]
        rankings = [[i for i, _ in kw]]
        for i, _ in kw:
            how.setdefault(i, []).append("keywords")
        if qvec is not None and L.matrix is not None and qvec.shape[0] == L.matrix.shape[1]:
            sims = rank.cosine(L.matrix, qvec)
            vec = sorted(((L.vec_rows[j], float(s)) for j, s in enumerate(sims) if L.vec_rows[j] in allowed_set), key=lambda x: (-x[1], x[0]))[:CANDIDATES]
            rankings.append([i for i, _ in vec])
            for i, _ in vec:
                how.setdefault(i, []).append("meaning")
        ranked = rank.rrf(rankings)[:top]
        matched = len(set().union(*map(set, rankings)))
    keep = retrievable(index)
    results = [
        {"key": L.keys[i], "score": round(s, 4), "matched": how.get(i, []), "fields": {k: L.fields[i].get(k) for k in keep}}
        for i, s in ranked
    ]
    return {"index": index["name"], "matches": matched, "results": results, "meaning_search": L.matrix is not None and qvec is not None}
