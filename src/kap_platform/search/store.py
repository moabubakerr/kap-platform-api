"""Reads and writes for search_index, search_doc and search_run.

`SearchStore` is the only class touching SQL here, so tests can swap in an in-memory store with the
same methods. Rows come back as plain dicts (ids as text).
"""
from __future__ import annotations

from typing import Any, Iterable

import asyncpg

ACTIVE = ("queued", "running")


class Conflict(Exception):
    pass


INDEX_FIELDS = ("name", "description", "source_id", "table_name", "key_column", "fields", "filters", "schedule_minutes", "next_run_at",
                "status", "version", "doc_count", "embedded_count", "last_error")
RUN_FIELDS = ("status", "counts", "error", "started_at", "finished_at")

_INDEX_SELECT = """
select i.id::text, i.tenant_id::text, i.name, i.description, i.source_id::text, s.name as source_name, i.table_name, i.key_column,
       i.fields, i.filters, i.schedule_minutes, i.next_run_at, i.status, i.version, i.doc_count, i.embedded_count, i.last_error,
       i.created_at, i.updated_at,
       (select jsonb_build_object('id', r.id, 'status', r.status, 'counts', r.counts, 'error', r.error, 'created_at', r.created_at, 'finished_at', r.finished_at)
          from search_run r where r.index_id = i.id order by r.created_at desc limit 1) as last_run
  from search_index i join pg_source s on s.id = i.source_id
"""
_RUN_SELECT = """
select r.id::text, r.tenant_id::text, r.index_id::text, i.name as index_name, r.trigger, r.status, r.counts, r.error,
       r.created_at, r.started_at, r.finished_at
  from search_run r join search_index i on i.id = r.index_id
"""


def _set_clause(fields: dict[str, Any], allowed: tuple[str, ...], start: int) -> tuple[str, list[Any]]:
    parts, args = [], []
    for k, v in fields.items():
        if k not in allowed:
            raise ValueError(f"unknown field {k}")
        args.append(v)
        parts.append(f"{k} = ${start + len(args) - 1}")
    return ", ".join(parts), args


class SearchStore:
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

    # ------------------------------------------------------------ indexes
    async def list_indexes(self, tenant_id: str) -> list[dict[str, Any]]:
        return [dict(r) for r in await self.pool.fetch(_INDEX_SELECT + " where i.tenant_id = $1 order by i.name", tenant_id)]

    async def get_index(self, tenant_id: str | None, index_id: str) -> dict[str, Any] | None:
        r = await self.pool.fetchrow(_INDEX_SELECT + " where i.id = $1 and ($2::uuid is null or i.tenant_id = $2)", index_id, tenant_id)
        return dict(r) if r else None

    async def get_index_by_name(self, tenant_id: str, name: str) -> dict[str, Any] | None:
        r = await self.pool.fetchrow(_INDEX_SELECT + " where i.tenant_id = $1 and i.name = $2", tenant_id, name)
        return dict(r) if r else None

    async def create_index(self, tenant_id: str, fields: dict[str, Any]) -> str:
        cols = [k for k in INDEX_FIELDS if k in fields]
        try:
            return await self.pool.fetchval(
                f"insert into search_index (tenant_id, {', '.join(cols)}) values ($1, {', '.join(f'${i + 2}' for i in range(len(cols)))}) returning id::text",
                tenant_id, *[fields[c] for c in cols],
            )
        except asyncpg.UniqueViolationError as exc:
            raise Conflict("An index with this name already exists.") from exc

    async def update_index(self, index_id: str, fields: dict[str, Any]) -> None:
        if not fields:
            return
        clause, args = _set_clause(fields, INDEX_FIELDS, 2)
        try:
            await self.pool.execute(f"update search_index set {clause}, updated_at = now() where id = $1", index_id, *args)
        except asyncpg.UniqueViolationError as exc:
            raise Conflict("An index with this name already exists.") from exc

    async def delete_index(self, tenant_id: str, index_id: str) -> None:
        await self.pool.execute("delete from search_index where tenant_id = $1 and id = $2", tenant_id, index_id)

    async def due_indexes(self, now: Any) -> list[dict[str, Any]]:
        return [dict(r) for r in await self.pool.fetch(_INDEX_SELECT + " where i.schedule_minutes is not null and i.next_run_at <= $1", now)]

    # ------------------------------------------------------------ documents
    async def all_docs(self, index_id: str) -> list[dict[str, Any]]:
        rows = await self.pool.fetch("select doc_key, fields, text, vector from search_doc where index_id = $1 order by doc_key", index_id)
        return [dict(r) for r in rows]

    async def doc_hashes(self, index_id: str) -> dict[str, tuple[str, bool]]:
        """key → (hash, has a vector)."""
        rows = await self.pool.fetch("select doc_key, hash, vector is not null as v from search_doc where index_id = $1", index_id)
        return {r["doc_key"]: (r["hash"], r["v"]) for r in rows}

    async def upsert_docs(self, index_id: str, docs: Iterable[dict[str, Any]]) -> None:
        async with self.pool.acquire() as conn, conn.transaction():
            for d in docs:
                await conn.execute(
                    """insert into search_doc (index_id, doc_key, fields, text, hash, vector) values ($1, $2, $3, $4, $5, $6)
                       on conflict (index_id, doc_key) do update set fields = excluded.fields, text = excluded.text, hash = excluded.hash,
                              vector = coalesce(excluded.vector, case when search_doc.hash = excluded.hash then search_doc.vector end), updated_at = now()""",
                    index_id, d["doc_key"], d["fields"], d["text"], d["hash"], d.get("vector"),
                )

    async def delete_docs(self, index_id: str, keys: list[str]) -> None:
        if keys:
            await self.pool.execute("delete from search_doc where index_id = $1 and doc_key = any($2::text[])", index_id, keys)

    async def counts(self, index_id: str) -> tuple[int, int]:
        r = await self.pool.fetchrow("select count(*)::int as n, count(vector)::int as v from search_doc where index_id = $1", index_id)
        return r["n"], r["v"]

    # ------------------------------------------------------------ runs
    async def create_run(self, tenant_id: str, index_id: str, trigger: str) -> str:
        return await self.pool.fetchval("insert into search_run (tenant_id, index_id, trigger) values ($1, $2, $3) returning id::text", tenant_id, index_id, trigger)

    async def get_run(self, tenant_id: str | None, run_id: str) -> dict[str, Any] | None:
        r = await self.pool.fetchrow(_RUN_SELECT + " where r.id = $1 and ($2::uuid is null or r.tenant_id = $2)", run_id, tenant_id)
        return dict(r) if r else None

    async def list_runs(self, tenant_id: str, index_id: str | None, limit: int) -> list[dict[str, Any]]:
        rows = await self.pool.fetch(_RUN_SELECT + " where r.tenant_id = $1 and ($2::uuid is null or r.index_id = $2) order by r.created_at desc limit $3", tenant_id, index_id, limit)
        return [dict(r) for r in rows]

    async def update_run(self, run_id: str, fields: dict[str, Any]) -> None:
        if not fields:
            return
        clause, args = _set_clause(fields, RUN_FIELDS, 2)
        await self.pool.execute(f"update search_run set {clause} where id = $1", run_id, *args)

    async def has_active_run(self, index_id: str) -> bool:
        return bool(await self.pool.fetchval("select count(*) from search_run where index_id = $1 and status = any($2::text[])", index_id, list(ACTIVE)))
