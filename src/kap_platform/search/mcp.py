"""MCP endpoint for KAP agents: /mcp/t/{tenant_id} (Streamable HTTP, JSON responses, no server stream).

Two fixed tools, so KAP's tenant configuration needs them added once and every new index works
without another change in KAP:
  list_search_indexes()                         the built indexes: what they hold, their fields, filter values
  search_index(index, query?, filters?, top?)   exact rows of one index, ranked by keywords and meaning

KAP sends `Authorization: Bearer <PLATFORM_MCP_TOKEN>` (set as the server's header when it is registered).
Methods: initialize, notifications/*, ping, tools/list, tools/call. Tool failures (unknown index,
bad filter) come back as tool results with isError, so the model can read and correct them.
"""
from __future__ import annotations

import hmac
import json
import logging
import uuid
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from ..config import Settings
from . import engine, rank, runner
from .query import describe, run_search

log = logging.getLogger(__name__)

PROTOCOLS = ("2025-06-18", "2025-03-26", "2024-11-05")
SERVER = {"name": "kap-platform-search", "version": "0.1.0"}

FILTER_SCHEMA = {
    "type": "array",
    "description": "Exact conditions on filterable fields, e.g. [{\"field\": \"governorate\", \"op\": \"=\", \"value\": \"Southern Governorate\"}, {\"field\": \"beds\", \"op\": \">\", \"value\": 100}]. "
                   "Operators: = != in > >= < <= between contains (in / between take a list).",
    "items": {
        "type": "object",
        "properties": {"field": {"type": "string"}, "op": {"type": "string", "enum": list(rank.OPS)}, "value": {"description": "a value, or a list for in / between"}},
        "required": ["field", "op", "value"],
    },
}

TOOLS: list[dict[str, Any]] = [
    {
        "name": "list_search_indexes",
        "description": "Lists the search indexes you can use, with what each holds, its fields (which are searchable and which can be filtered) and the allowed values of short text fields. Call it first when you are not sure which index or field to use.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "search_index",
        "description": "Searches one index and returns the exact matching rows with their fields. Use `query` for words or meaning (e.g. \"telehealth for remote villages\"), `filters` for exact conditions, or both. "
                       "Quote numbers and names from the returned fields; if no row matches, say there is no record.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "index": {"type": "string", "description": "Index name, e.g. rimal_facilities (see list_search_indexes)."},
                "query": {"type": "string", "description": "What to look for, in words. Leave out to list rows by filters only."},
                "filters": FILTER_SCHEMA,
                "top": {"type": "integer", "minimum": 1, "maximum": 20, "default": 5, "description": "How many rows to return."},
            },
            "required": ["index"],
        },
    },
]


def _result(id_: Any, result: Any) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": id_, "result": result}


def _error(id_: Any, code: int, message: str) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": id_, "error": {"code": code, "message": message}}


def _tool_text(payload: Any, is_error: bool = False) -> dict[str, Any]:
    text = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False, default=str)
    out: dict[str, Any] = {"content": [{"type": "text", "text": text}], "isError": is_error}
    if not is_error and isinstance(payload, dict):
        out["structuredContent"] = payload
    return out


def register(app: FastAPI, settings: Settings) -> None:
    def authorised(request: Request) -> bool:
        if not settings.mcp_token:
            return False
        auth = request.headers.get("authorization", "")
        token = auth.removeprefix("Bearer ").strip() if auth.lower().startswith("bearer ") else ""
        return bool(token) and hmac.compare_digest(token, settings.mcp_token)

    async def call_tool(tenant_id: str, name: str, args: dict[str, Any], pool: Any) -> dict[str, Any]:
        st = runner.SERVICES.store(pool)
        if name == "list_search_indexes":
            out = []
            for i in await st.list_indexes(tenant_id):
                if not i["version"]:
                    continue
                out.append(describe(i, await engine.CACHE.get(st, i)))
            return _tool_text({"indexes": out} if out else "There are no search indexes yet.")
        if name == "search_index":
            idx_name = str(args.get("index") or "").strip()
            index = await st.get_index_by_name(tenant_id, idx_name) if idx_name else None
            if index is None or not index["version"]:
                names = [i["name"] for i in await st.list_indexes(tenant_id) if i["version"]]
                return _tool_text(f"Unknown index {idx_name!r}. Available indexes: {', '.join(names) or 'none'}.", True)
            try:
                top = int(args.get("top") or 5)
            except (TypeError, ValueError):
                top = 5
            try:
                return _tool_text(await run_search(pool, settings, index, args.get("query"), args.get("filters"), top))
            except rank.FilterError as exc:
                return _tool_text(f"Filter not accepted: {exc}", True)
        return _tool_text(f"Unknown tool {name!r}.", True)

    async def handle(tenant_id: str, msg: Any, pool: Any, session: dict[str, str]) -> dict[str, Any] | None:
        if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0" or "method" not in msg:
            return _error(msg.get("id") if isinstance(msg, dict) else None, -32600, "Invalid request")
        method, id_, params = msg["method"], msg.get("id"), msg.get("params") or {}
        if "id" not in msg:  # a notification (e.g. notifications/initialized): no answer
            return None
        if method == "initialize":
            asked = params.get("protocolVersion")
            session["id"] = uuid.uuid4().hex
            return _result(id_, {"protocolVersion": asked if asked in PROTOCOLS else PROTOCOLS[0], "capabilities": {"tools": {"listChanged": False}}, "serverInfo": SERVER,
                                 "instructions": "Search the organisation's indexed tables. Call list_search_indexes to see the indexes and their fields, then search_index."})
        if method == "ping":
            return _result(id_, {})
        if method == "tools/list":
            return _result(id_, {"tools": TOOLS})
        if method == "tools/call":
            try:
                return _result(id_, await call_tool(tenant_id, str(params.get("name")), params.get("arguments") or {}, pool))
            except Exception as exc:  # report to the model, keep the session
                log.exception("MCP tool %s failed", params.get("name"))
                return _result(id_, _tool_text(f"The search failed: {type(exc).__name__}: {exc}", True))
        return _error(id_, -32601, f"Method not found: {method}")

    @app.post("/mcp/t/{tenant_id}")
    async def mcp_post(tenant_id: str, request: Request) -> Response:
        if not authorised(request):
            return JSONResponse({"error": "unauthorized"}, status_code=401)
        try:
            request.app.state.kap.tenant(tenant_id)
        except KeyError:
            return JSONResponse({"error": "unknown tenant"}, status_code=404)
        try:
            body = await request.json()
        except ValueError:
            return JSONResponse(_error(None, -32700, "Parse error"), status_code=400)
        session: dict[str, str] = {}
        pool = request.app.state.pool
        if isinstance(body, list):
            out = [r for r in [await handle(tenant_id, m, pool, session) for m in body] if r is not None]
        else:
            r = await handle(tenant_id, body, pool, session)
            out = r  # type: ignore[assignment]
        if not out:
            return Response(status_code=202)
        headers = {"Mcp-Session-Id": session["id"]} if "id" in session else {}
        return JSONResponse(out, headers=headers)

    @app.get("/mcp/t/{tenant_id}")
    async def mcp_get(tenant_id: str) -> Response:
        return Response(status_code=405, headers={"Allow": "POST"})  # no server-initiated stream

    @app.delete("/mcp/t/{tenant_id}")
    async def mcp_delete(tenant_id: str) -> Response:
        return Response(status_code=204)
