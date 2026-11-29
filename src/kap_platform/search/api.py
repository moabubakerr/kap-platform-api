"""REST routes for search indexes (registered by api/app.py).

  GET/POST            /api/t/{tid}/search-indexes                 POST creates the index and starts its first build
  GET/PATCH/DELETE    /api/t/{tid}/search-indexes/{id}
  POST                /api/t/{tid}/search-indexes/{id}/build      rebuild / refresh now
  POST                /api/t/{tid}/search-indexes/{id}/search     try a search (as an agent would)
  GET                 /api/t/{tid}/search-runs                    ?index_id=
  GET                 /api/t/{tid}/search-runs/{id}
  GET                 /api/t/{tid}/search-mcp                     how KAP reaches the MCP tools (URL, header, tools)
  POST                /api/t/{tid}/search-mcp/register            register (or update) the MCP server in KAP, then check it
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import Response
from pydantic import BaseModel, Field

from ..config import Settings
from ..kap.client import KapClient, KapError
from ..pgsource import export as pg_export
from . import engine, mcp, rank, runner, spec as spec_mod
from .query import describe, run_search
from .store import Conflict

MCP_SERVER_NAME = "platform_search"


class IndexIn(BaseModel):
    name: str
    description: str = Field("", max_length=1000)
    source_id: str
    table: str
    key: str
    fields: list[dict[str, Any]]
    filters: list[dict[str, Any]] = Field(default_factory=list)
    schedule_minutes: int | None = Field(None, ge=15, le=60 * 24 * 31)


class IndexPatch(BaseModel):
    description: str | None = Field(None, max_length=1000)
    table: str | None = None
    key: str | None = None
    fields: list[dict[str, Any]] | None = None
    filters: list[dict[str, Any]] | None = None
    schedule_minutes: int | None = Field(None, ge=15, le=60 * 24 * 31)


class SearchIn(BaseModel):
    query: str | None = Field(None, max_length=2000)
    filters: Any = None
    top: int = Field(5, ge=1, le=20)


def index_out(i: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": i["id"], "name": i["name"], "description": i["description"], "source_id": i["source_id"], "source_name": i.get("source_name"),
        "table": i["table_name"], "key": i["key_column"], "fields": i["fields"], "filters": i["filters"] or [],
        "schedule_minutes": i.get("schedule_minutes"), "next_run_at": i.get("next_run_at"), "status": i["status"], "version": i["version"],
        "doc_count": i["doc_count"], "embedded_count": i["embedded_count"], "last_error": i.get("last_error"), "last_run": i.get("last_run"),
        "created_at": i["created_at"], "updated_at": i["updated_at"],
    }


def run_out(r: dict[str, Any]) -> dict[str, Any]:
    return {k: r.get(k) for k in ("id", "index_id", "index_name", "trigger", "status", "counts", "error", "created_at", "started_at", "finished_at")}


def mcp_url(settings: Settings, tenant_id: str) -> str:
    return f"{settings.public_base_url.rstrip('/')}/mcp/t/{tenant_id}"


def register(app: FastAPI, settings: Settings, require_key: Callable, err: Callable[..., HTTPException]) -> None:
    router = APIRouter(prefix="/api/t/{tenant_id}", dependencies=[Depends(require_key)])

    def tenant(tenant_id: str, request: Request) -> str:
        try:
            request.app.state.kap.tenant(tenant_id)
        except KeyError:
            raise err(404, "tenant_not_configured", "This tenant is not configured in the platform layer.")
        return tenant_id

    def store(request: Request) -> Any:
        return runner.SERVICES.store(request.app.state.pool)

    def check_id(v: str | None, what: str) -> None:
        if v is None:
            return
        try:
            uuid.UUID(v)
        except ValueError:
            raise err(404, "not_found", f"No such {what}.")

    async def get_index(st: Any, tid: str, iid: str) -> dict[str, Any]:
        check_id(iid, "index")
        i = await st.get_index(tid, iid)
        if i is None:
            raise err(404, "not_found", "No such index.")
        return i

    async def validate(tid: str, raw: dict[str, Any]) -> dict[str, Any]:
        """Shape and columns of a definition; returns it with each field's kind."""
        spec, problems = spec_mod.normalize(raw)
        if problems:
            raise err(422, "validation_error", "; ".join(problems), {"problems": problems})
        check_id(raw.get("source_id"), "source")
        src = await pg_export.SERVICES.store(app.state.pool).get_source(tid, raw["source_id"])
        if src is None:
            raise err(404, "not_found", "No such source.")
        schema, table = spec["table"].split(".", 1)
        try:
            async with pg_export.SERVICES.open(pg_export.source_params(src, settings)) as session:
                spec, problems = spec_mod.check(spec, await session.columns(schema, table))
        except Exception as exc:  # unreachable source, wrong password …
            raise err(422, "source_unavailable", pg_export.describe_error(exc))
        if problems:
            raise err(422, "validation_error", "; ".join(problems), {"problems": problems})
        return spec

    # ------------------------------------------------------------ indexes
    @router.get("/search-indexes")
    async def list_indexes(tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        items = [index_out(i) for i in await st.list_indexes(tid)]
        return {"items": items, "total": len(items), "limit": len(items), "offset": 0, "has_next": False}

    @router.post("/search-indexes", status_code=201)
    async def create_index(body: IndexIn, request: Request, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        spec = await validate(tid, body.model_dump())
        now = datetime.now(timezone.utc)
        try:
            iid = await st.create_index(tid, {
                "name": spec["name"], "description": spec["description"], "source_id": body.source_id, "table_name": spec["table"], "key_column": spec["key"],
                "fields": spec["fields"], "filters": spec["filters"], "schedule_minutes": body.schedule_minutes,
                "next_run_at": now + timedelta(minutes=body.schedule_minutes) if body.schedule_minutes else None,
            })
        except Conflict as exc:
            raise err(409, "conflict", str(exc))
        i = await get_index(st, tid, iid)
        await runner.start_build(st, request.app.state.pool, i)
        return index_out(await get_index(st, tid, iid))

    @router.get("/search-indexes/{index_id}")
    async def read_index(index_id: str, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        return index_out(await get_index(st, tid, index_id))

    @router.patch("/search-indexes/{index_id}")
    async def patch_index(index_id: str, body: IndexPatch, request: Request, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        i = await get_index(st, tid, index_id)
        p = body.model_dump(exclude_unset=True)
        fields: dict[str, Any] = {}
        if "description" in p and p["description"] is not None:
            fields["description"] = p["description"].strip()
        if "schedule_minutes" in p:
            fields["schedule_minutes"] = p["schedule_minutes"]
            fields["next_run_at"] = datetime.now(timezone.utc) + timedelta(minutes=p["schedule_minutes"]) if p["schedule_minutes"] else None
        definition = {k: p[k] for k in ("table", "key", "fields", "filters") if p.get(k) is not None}
        if definition:
            spec = await validate(tid, {"name": i["name"], "description": i["description"], "source_id": i["source_id"], "table": i["table_name"],
                                        "key": i["key_column"], "fields": i["fields"], "filters": i["filters"], **definition})
            fields.update(table_name=spec["table"], key_column=spec["key"], fields=spec["fields"], filters=spec["filters"])
        await st.update_index(index_id, fields)
        if definition:
            await runner.start_build(st, request.app.state.pool, await get_index(st, tid, index_id))
        return index_out(await get_index(st, tid, index_id))

    @router.delete("/search-indexes/{index_id}", status_code=204)
    async def delete_index(index_id: str, tid: str = Depends(tenant), st: Any = Depends(store)) -> Response:
        await get_index(st, tid, index_id)
        await st.delete_index(tid, index_id)
        engine.CACHE.drop(index_id)
        return Response(status_code=204)

    @router.post("/search-indexes/{index_id}/build", status_code=201)
    async def build_now(index_id: str, request: Request, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        i = await get_index(st, tid, index_id)
        rid = await runner.start_build(st, request.app.state.pool, i)
        if rid is None:
            raise err(409, "conflict", "A build of this index is already running.")
        return run_out(await st.get_run(tid, rid))

    @router.post("/search-indexes/{index_id}/search")
    async def try_search(index_id: str, body: SearchIn, request: Request, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        i = await get_index(st, tid, index_id)
        if i["status"] != "ready" and not i["version"]:
            raise err(409, "not_ready", "The index has not been built yet.")
        try:
            return await run_search(request.app.state.pool, settings, i, body.query, body.filters, body.top)
        except rank.FilterError as exc:
            raise err(422, "validation_error", str(exc))

    # ------------------------------------------------------------ runs
    @router.get("/search-runs")
    async def list_runs(index_id: str | None = None, limit: int = Query(50, ge=1, le=200), tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        check_id(index_id, "index")
        items = [run_out(r) for r in await st.list_runs(tid, index_id, limit)]
        return {"items": items, "total": len(items), "limit": limit, "offset": 0, "has_next": False}

    @router.get("/search-runs/{run_id}")
    async def read_run(run_id: str, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        check_id(run_id, "run")
        r = await st.get_run(tid, run_id)
        if r is None:
            raise err(404, "not_found", "No such run.")
        return run_out(r)

    # ------------------------------------------------------------ MCP registration in KAP
    @router.get("/search-mcp")
    async def mcp_info(tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        indexes = [i for i in await st.list_indexes(tid) if i["version"]]
        return {
            "server_name": MCP_SERVER_NAME, "url": mcp_url(settings, tid), "header": "Authorization", "token_set": bool(settings.mcp_token),
            "tools": [t["name"] for t in mcp.TOOLS], "indexes": [describe(i) for i in indexes],
        }

    @router.post("/search-mcp/register")
    async def mcp_register(request: Request, tid: str = Depends(tenant)) -> dict[str, Any]:
        if not settings.mcp_token:
            raise err(503, "mcp_token_not_configured", "Set PLATFORM_MCP_TOKEN on the platform first: KAP sends it with every tool call.")
        kap: KapClient = request.app.state.kap
        body = {"name": MCP_SERVER_NAME, "type": "streamable_http", "base_url": mcp_url(settings, tid), "headers": {"Authorization": f"Bearer {settings.mcp_token}"},
                "timeout_seconds": 30, "tool_max_retries": 1, "verify_tls": False}
        existing = None
        async for s in kap.paginate(tid, "/api/mcp-servers"):
            if s.get("name") == MCP_SERVER_NAME:
                existing = s
                break
        try:
            if existing and existing.get("is_active", True):
                srv = await kap.request(tid, "PATCH", f"/api/mcp-servers/{existing['id']}", json={k: body[k] for k in ("base_url", "headers", "timeout_seconds", "tool_max_retries", "verify_tls")})
            else:
                srv = await kap.request(tid, "POST", "/api/mcp-servers", json=body)
            check = await kap.request(tid, "POST", f"/api/mcp-servers/{srv['id']}/check")
        except KapError as exc:
            raise err(502 if exc.status >= 500 else 422, "kap_error", f"KAP refused the MCP server: {exc}", {"kap_status": exc.status, "kap_body": exc.body})
        return {"server": {k: srv.get(k) for k in ("id", "name", "type", "base_url", "is_active")}, "check": check, "tools": [t["name"] for t in mcp.TOOLS]}

    app.include_router(router)
