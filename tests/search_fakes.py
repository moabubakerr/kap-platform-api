"""In-memory stand-ins for search indexes: store and embedder."""
from __future__ import annotations

import copy
import hashlib
import uuid
from datetime import datetime, timezone
from typing import Any

import numpy as np

from kap_platform.search.rank import normalise, tokens
from kap_platform.search.store import ACTIVE, Conflict

DIM = 64
# words that mean the same thing share a vector direction, so "meaning" search finds them without shared words
SYNONYMS = {"remote": "far", "villages": "far", "village": "far", "distant": "far", "rural": "far", "video": "telehealth", "telemedicine": "telehealth", "online": "telehealth"}


def now() -> datetime:
    return datetime.now(timezone.utc)


class FakeEmbedder:
    def __init__(self, enabled: bool = True, fail: bool = False):
        self.enabled, self.fail = enabled, fail
        self.calls: list[list[str]] = []

    async def embed(self, texts):
        from kap_platform.search.embed import EmbedError

        if self.fail:
            raise EmbedError("embedding server answered 503")
        self.calls.append(list(texts))
        out = []
        for t in texts:
            v = np.zeros(DIM, dtype=np.float32)
            for w in tokens(t):
                w = SYNONYMS.get(w, w)
                v[int(hashlib.md5(w.encode()).hexdigest(), 16) % DIM] += 1.0
            out.append(normalise(v))
        return out

    async def aclose(self):
        pass


class MemorySearchStore:
    def __init__(self, db: dict[str, Any], sources: dict[str, Any] | None = None):
        self.db = db
        self.sources = sources if sources is not None else {}
        for k in ("indexes", "docs", "runs"):
            db.setdefault(k, {})

    def _index_row(self, i):
        runs = sorted((r for r in self.db["runs"].values() if r["index_id"] == i["id"]), key=lambda r: r["created_at"], reverse=True)
        last = runs[0] if runs else None
        src = self.sources.get(i["source_id"]) or {}
        return {**copy.deepcopy(i), "source_name": src.get("name"),
                "last_run": {k: last[k] for k in ("id", "status", "counts", "error", "created_at", "finished_at")} if last else None}

    async def list_indexes(self, tenant_id):
        return [self._index_row(i) for i in sorted(self.db["indexes"].values(), key=lambda i: i["name"]) if i["tenant_id"] == tenant_id]

    async def get_index(self, tenant_id, index_id):
        i = self.db["indexes"].get(index_id)
        return self._index_row(i) if i and (tenant_id is None or i["tenant_id"] == tenant_id) else None

    async def get_index_by_name(self, tenant_id, name):
        i = next((i for i in self.db["indexes"].values() if i["tenant_id"] == tenant_id and i["name"] == name), None)
        return self._index_row(i) if i else None

    async def create_index(self, tenant_id, fields):
        if any(i["tenant_id"] == tenant_id and i["name"] == fields["name"] for i in self.db["indexes"].values()):
            raise Conflict("An index with this name already exists.")
        iid = str(uuid.uuid4())
        self.db["indexes"][iid] = {"id": iid, "tenant_id": tenant_id, "description": "", "filters": [], "schedule_minutes": None, "next_run_at": None, "status": "new",
                                   "version": 0, "doc_count": 0, "embedded_count": 0, "last_error": None, "created_at": now(), "updated_at": now(), **copy.deepcopy(fields)}
        self.db["docs"][iid] = {}
        return iid

    async def update_index(self, index_id, fields):
        self.db["indexes"][index_id].update(copy.deepcopy(fields), updated_at=now())

    async def delete_index(self, tenant_id, index_id):
        self.db["indexes"].pop(index_id, None)
        self.db["docs"].pop(index_id, None)

    async def due_indexes(self, when):
        return [self._index_row(i) for i in self.db["indexes"].values() if i["schedule_minutes"] and i["next_run_at"] and i["next_run_at"] <= when]

    async def all_docs(self, index_id):
        return [copy.deepcopy(d) for _, d in sorted(self.db["docs"][index_id].items())]

    async def doc_hashes(self, index_id):
        return {k: (d["hash"], d.get("vector") is not None) for k, d in self.db["docs"][index_id].items()}

    async def upsert_docs(self, index_id, docs):
        for d in docs:
            old = self.db["docs"][index_id].get(d["doc_key"])
            vec = d.get("vector")
            if vec is None and old and old["hash"] == d["hash"]:
                vec = old.get("vector")
            self.db["docs"][index_id][d["doc_key"]] = {"doc_key": d["doc_key"], "fields": copy.deepcopy(d["fields"]), "text": d["text"], "hash": d["hash"], "vector": vec}

    async def delete_docs(self, index_id, keys):
        for k in keys:
            self.db["docs"][index_id].pop(k, None)

    async def counts(self, index_id):
        docs = self.db["docs"][index_id].values()
        return len(docs), sum(1 for d in docs if d.get("vector") is not None)

    async def create_run(self, tenant_id, index_id, trigger):
        rid = str(uuid.uuid4())
        self.db["runs"][rid] = {"id": rid, "tenant_id": tenant_id, "index_id": index_id, "trigger": trigger, "status": "queued", "counts": None, "error": None,
                                "created_at": now(), "started_at": None, "finished_at": None}
        return rid

    async def get_run(self, tenant_id, run_id):
        r = self.db["runs"].get(run_id)
        if not r or (tenant_id is not None and r["tenant_id"] != tenant_id):
            return None
        return {**copy.deepcopy(r), "index_name": self.db["indexes"].get(r["index_id"], {}).get("name")}

    async def list_runs(self, tenant_id, index_id, limit):
        rs = sorted((r for r in self.db["runs"].values() if r["tenant_id"] == tenant_id and (not index_id or r["index_id"] == index_id)), key=lambda r: r["created_at"], reverse=True)
        return [await self.get_run(None, r["id"]) for r in rs[:limit]]

    async def update_run(self, run_id, fields):
        self.db["runs"][run_id].update(copy.deepcopy(fields))

    async def has_active_run(self, index_id):
        return any(r["index_id"] == index_id and r["status"] in ACTIVE for r in self.db["runs"].values())
