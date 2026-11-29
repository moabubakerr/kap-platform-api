"""Building and refreshing search indexes on the job queue.

  search_build {run_id}: read the source table (read-only, row filters, at most search_max_rows) →
                         compare each row's hash with the indexed one → embed new and changed rows
                         (and rows still without a vector) → save, delete rows that are gone →
                         bump the index version when anything changed.
The scheduler tick starts a build for indexes whose refresh is due.
"""
from __future__ import annotations

import hashlib
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Mapping

from .. import queue
from ..config import Settings
from ..pgsource import export as pg_export
from . import spec as spec_mod
from .embed import EmbedError, Embedder
from .rank import jsonable
from .store import SearchStore

log = logging.getLogger(__name__)


class Services:
    def __init__(self, store_factory: Callable[[Any], Any] = SearchStore, embedder_factory: Callable[[Settings], Any] = Embedder):
        self.store_factory, self.embedder_factory = store_factory, embedder_factory

    def store(self, pool: Any) -> Any:
        return self.store_factory(pool)

    def embedder(self, settings: Settings) -> Any:
        return self.embedder_factory(settings)


SERVICES = Services()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def spec_of(index: Mapping[str, Any]) -> dict[str, Any]:
    return {"name": index["name"], "table": index["table_name"], "key": index["key_column"], "fields": index["fields"], "filters": index["filters"] or []}


def doc_of(index: Mapping[str, Any], row: Mapping[str, Any]) -> dict[str, Any]:
    """One indexed document from a source row: stored fields, searchable text, content hash."""
    fields = {f["name"]: jsonable(row.get(f["name"])) for f in index["fields"] if f.get("retrievable") or f.get("filterable")}
    lines = []
    for f in index["fields"]:
        if f.get("searchable"):
            v = row.get(f["name"])
            if v is not None and str(v).strip():
                lines.append(f"{f.get('label') or f['name']}: {str(v).strip()}")
    text = "\n".join(lines)
    h = hashlib.sha256(json.dumps({"f": fields, "t": text}, sort_keys=True, ensure_ascii=False, default=str).encode("utf-8")).hexdigest()
    return {"doc_key": str(row["__key"]), "fields": fields, "text": text, "hash": h}


async def enqueue_build(pool: Any, tenant_id: str, run_id: str) -> None:
    await queue.enqueue(pool, "search_build", {"run_id": run_id}, tenant_id=tenant_id, idempotency_key=f"searchbuild:{run_id}", max_attempts=2)


async def start_build(st: Any, pool: Any, index: Mapping[str, Any], trigger: str = "manual") -> str | None:
    """Queue a build unless one is already going. Returns the run id (None when busy)."""
    if await st.has_active_run(index["id"]):
        return None
    rid = await st.create_run(index["tenant_id"], index["id"], trigger)
    await enqueue_build(pool, index["tenant_id"], rid)
    return rid


async def build(pool: Any, settings: Settings, run_id: str) -> dict[str, Any]:
    st = SERVICES.store(pool)
    run = await st.get_run(None, run_id)
    if run is None or run["status"] not in ("queued", "running"):
        return {"skipped": "run is not active"}
    index = await st.get_index(None, run["index_id"])
    await st.update_run(run_id, {"status": "running", "started_at": _now()})
    await st.update_index(index["id"], {"status": "building" if index["status"] != "ready" else "ready"})
    counts = {"read": 0, "new": 0, "changed": 0, "removed": 0, "unchanged": 0, "embedded": 0}
    try:
        src = await pg_export.SERVICES.store(pool).get_source(index["tenant_id"], index["source_id"])
        if src is None:
            raise RuntimeError("the source of this index no longer exists")
        spec = spec_of(index)
        schema, table = spec["table"].split(".", 1)
        async with pg_export.SERVICES.open(pg_export.source_params(src, settings)) as session:
            spec, problems = spec_mod.check(spec, await session.columns(schema, table))
            if problems:
                raise ValueError("; ".join(problems))
            sql, args = spec_mod.read_sql(spec)
            rows = await session.fetch(f"{sql}\n limit {settings.search_max_rows + 1}", *args)
        if len(rows) > settings.search_max_rows:
            raise ValueError(f"the table has more than {settings.search_max_rows:,} rows after the filters; narrow it with a filter or a view")
        index = {**index, "fields": spec["fields"]}  # kinds as of now
        docs = [doc_of(index, dict(r)) for r in rows]
        counts["read"] = len(docs)
        known = await st.doc_hashes(index["id"])
        seen = set()
        to_save, to_embed = [], []
        for d in docs:
            seen.add(d["doc_key"])
            old = known.get(d["doc_key"])
            if old is None:
                counts["new"] += 1
            elif old[0] != d["hash"]:
                counts["changed"] += 1
            else:
                counts["unchanged"] += 1
                if old[1]:
                    continue  # unchanged and already embedded
            to_save.append(d)
            if d["text"]:
                to_embed.append(d)
        removed = [k for k in known if k not in seen]
        counts["removed"] = len(removed)
        embed_note = None
        emb = SERVICES.embedder(settings)
        try:
            if emb.enabled and to_embed:
                try:
                    vecs = await emb.embed([d["text"] for d in to_embed])
                    for d, v in zip(to_embed, vecs):
                        d["vector"] = v.astype("float32").tobytes()
                    counts["embedded"] = len(vecs)
                except EmbedError as exc:
                    embed_note = f"meaning search unavailable for the new rows: {exc}"
        finally:
            await emb.aclose()
        # unchanged rows without a vector are only re-saved when they got one
        to_save = [d for d in to_save if d.get("vector") is not None or known.get(d["doc_key"], ("", False))[0] != d["hash"]]
        await st.upsert_docs(index["id"], to_save)
        await st.delete_docs(index["id"], removed)
        n, v = await st.counts(index["id"])
        changed = bool(to_save or removed)
        upd: dict[str, Any] = {"status": "ready", "doc_count": n, "embedded_count": v, "last_error": embed_note, "fields": spec["fields"]}
        if changed or index["version"] == 0:
            upd["version"] = index["version"] + 1
        if index.get("schedule_minutes"):
            upd["next_run_at"] = _now() + timedelta(minutes=int(index["schedule_minutes"]))
        await st.update_index(index["id"], upd)
        await st.update_run(run_id, {"status": "succeeded", "counts": counts, "error": embed_note, "finished_at": _now()})
        return {"status": "succeeded", **counts}
    except Exception as exc:
        msg = str(exc) if type(exc) in (ValueError, RuntimeError) else pg_export.describe_error(exc)
        await st.update_run(run_id, {"status": "failed", "counts": counts, "error": msg[:2000], "finished_at": _now()})
        await st.update_index(index["id"], {"status": "ready" if index.get("version") else "failed", "last_error": msg[:2000]})
        return {"status": "failed", "error": msg}


async def handle_search_build(pool: Any, kap: Any, settings: Settings, job: queue.Job) -> dict[str, Any]:
    return await build(pool, settings, job.payload["run_id"])


async def schedule_tick(pool: Any, settings: Settings, now: datetime | None = None) -> list[str]:
    st = SERVICES.store(pool)
    started = []
    for index in await st.due_indexes(now or _now()):
        rid = await start_build(st, pool, index, "schedule")
        await st.update_index(index["id"], {"next_run_at": (now or _now()) + timedelta(minutes=int(index["schedule_minutes"]))})
        if rid:
            started.append(rid)
    return started
