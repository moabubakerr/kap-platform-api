"""Agent prompt versions (registered by api/app.py).

KAP stores an agent's system prompt but never returns it, so the platform keeps each saved
version for the console: every browser and every user sees the same history.

  GET   /api/t/{tid}/prompt-versions/{agent}          newest first: {items: [{n, at, by, note, blocks, text}]}
  POST  /api/t/{tid}/prompt-versions/{agent}          {text, blocks?, by?, note?} → the new version (201),
                                                      or the latest one (200) when the text is unchanged
  POST  /api/t/{tid}/prompt-versions/{agent}/rename   {to}: the agent was renamed in KAP
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Callable

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request
from fastapi.responses import Response
from pydantic import BaseModel, Field

from .config import Settings
from .kap.client import KapClient

# a KAP agent's name; spaces since 9 Dec 2026 (the Ask AI agents carry the customer document's names, "Composer Agent")
AGENT = r"^[A-Za-z0-9_.-][A-Za-z0-9_. -]{0,119}$"
KEEP = 50  # versions kept per agent


class VersionIn(BaseModel):
    text: str = Field(min_length=1, max_length=64_000)
    blocks: list[dict[str, Any]] = Field(default_factory=list, max_length=200)
    by: str = Field("", max_length=200)
    note: str = Field("", max_length=2000)


class RenameIn(BaseModel):
    to: str = Field(pattern=AGENT)


def key(agent: str) -> str:
    return agent.strip().lower()


def out(r: dict[str, Any]) -> dict[str, Any]:
    at = r["at"]
    return {"n": r["n"], "at": at.isoformat() if hasattr(at, "isoformat") else at, "by": r["by_user"], "note": r["note"], "blocks": r["blocks"] or [], "text": r["text"]}


class PromptStore:
    def __init__(self, pool: Any):
        self.pool = pool

    async def list(self, tid: str, agent: str) -> list[dict[str, Any]]:
        rows = await self.pool.fetch(
            "select n, text, blocks, by_user, note, at from prompt_version where tenant_id = $1 and agent = $2 order by n desc limit $3",
            tid, key(agent), KEEP)
        return [dict(r) for r in rows]

    async def add(self, tid: str, agent: str, v: VersionIn) -> tuple[dict[str, Any], bool]:
        """The new version and True, or the latest and False when its text is the same."""
        async with self.pool.acquire() as conn, conn.transaction():
            await conn.execute("select pg_advisory_xact_lock(hashtext($1))", f"{tid}:{key(agent)}")
            last = await conn.fetchrow(
                "select n, text, blocks, by_user, note, at from prompt_version where tenant_id = $1 and agent = $2 order by n desc limit 1",
                tid, key(agent))
            if last and last["text"] == v.text:
                return dict(last), False
            r = await conn.fetchrow(
                """insert into prompt_version (tenant_id, agent, n, text, blocks, by_user, note)
                   values ($1, $2, $3, $4, $5, $6, $7) returning n, text, blocks, by_user, note, at""",
                tid, key(agent), (last["n"] if last else 0) + 1, v.text, v.blocks, v.by.strip(), v.note.strip())
            await conn.execute("delete from prompt_version where tenant_id = $1 and agent = $2 and n <= $3", tid, key(agent), r["n"] - KEEP)
            return dict(r), True

    async def rename(self, tid: str, agent: str, to: str) -> None:
        if key(agent) == key(to):
            return
        async with self.pool.acquire() as conn, conn.transaction():
            await conn.execute("delete from prompt_version where tenant_id = $1 and agent = $2", tid, key(to))
            await conn.execute("update prompt_version set agent = $3 where tenant_id = $1 and agent = $2", tid, key(agent), key(to))


@dataclass
class Services:
    store_factory: Callable[[Any], Any] = PromptStore

    def store(self, pool: Any) -> Any:
        return self.store_factory(pool)


SERVICES = Services()


def register(app: FastAPI, settings: Settings, require_key: Callable, err: Callable[..., HTTPException]) -> None:
    router = APIRouter(prefix="/api/t/{tenant_id}/prompt-versions", dependencies=[Depends(require_key)])

    def tenant(tenant_id: str, request: Request) -> str:
        kap: KapClient = request.app.state.kap
        try:
            kap.tenant(tenant_id)
        except KeyError:
            raise err(404, "tenant_not_configured", "This tenant is not configured in the platform layer.")
        return tenant_id

    def agent_name(agent: str) -> str:
        if not re.match(AGENT, agent):
            raise err(422, "validation_error", "Agent: the KAP agent's name.")
        return agent

    def store(request: Request) -> Any:
        return SERVICES.store(request.app.state.pool)

    @router.get("/{agent}")
    async def list_versions(agent: str, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        return {"items": [out(r) for r in await st.list(tid, agent_name(agent))]}

    @router.post("/{agent}")
    async def add_version(agent: str, body: VersionIn, response: Response, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        r, created = await st.add(tid, agent_name(agent), body)
        response.status_code = 201 if created else 200
        return out(r)

    @router.post("/{agent}/rename", status_code=204)
    async def rename(agent: str, body: RenameIn, tid: str = Depends(tenant), st: Any = Depends(store)) -> Response:
        await st.rename(tid, agent_name(agent), body.to)
        return Response(status_code=204)

    app.include_router(router)
