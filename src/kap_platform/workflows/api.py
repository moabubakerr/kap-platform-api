"""REST routes for workflows (registered by api/app.py).

  GET                 /api/t/{tid}/workflows
  GET/PUT/DELETE      /api/t/{tid}/workflows/{id}                   the console's workflow document
  GET/POST            /api/t/{tid}/workflow-runs                    ?workflow_id=&trigger=&session_id=&job_id= ; POST starts a run
                                                                    (job_id: the run one of whose steps is that KAP job)
                                                                    (an application sends trigger "app", context and meta)
  GET                 /api/t/{tid}/workflow-runs/{id}               with one entry per step and the outcome (graph.outcome);
                                                                    ?include=data adds outcome.data: the agents' tool results (run_data)
  GET                 /api/t/{tid}/workflow-runs/{id}/events        Server-Sent Events while the run goes: run, step, delta, replace, end
  POST                /api/t/{tid}/workflow-runs/{id}/cancel
  POST                /api/t/{tid}/workflow-runs/{id}/steps/{node}/review   a person approves or rejects a waiting step
"""
from __future__ import annotations

import asyncio
import json
import re
import uuid
from datetime import datetime, timezone
from typing import Any, AsyncIterator, Callable, Literal

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import Response, StreamingResponse
from pydantic import BaseModel, Field, field_validator

from ..config import Settings
from ..kap.client import KapClient
from . import graph, runner, start, tooldocs
from .store import ACTIVE

WF_ID = r"^[a-z][a-z0-9_]{2,40}$"
DOC_MAX = 512_000


class DocIn(BaseModel):
    doc: dict[str, Any]


META_KEYS = 20
META_VALUE = 500


class RunIn(BaseModel):
    workflow_id: str = Field(pattern=WF_ID)
    input: str = Field(min_length=1, max_length=8000)
    version: str | None = Field(None, max_length=20)
    cfg: dict[str, Any] | None = None  # test of unsaved designer changes
    trigger: Literal["test", "api", "eval", "schedule", "app"] = "test"
    created_by: str | None = Field(None, max_length=200)
    # an application's run (trigger "app"): the conversation so far, and its own references
    # ({source, session_id, message_id, user}) to find the run again from the console
    context: str | None = Field(None, max_length=16000)
    meta: dict[str, str | int | float | bool | None] | None = None

    @field_validator("meta")
    @classmethod
    def _small_meta(cls, v: dict[str, Any] | None) -> dict[str, Any] | None:
        if v is None:
            return v
        if len(v) > META_KEYS:
            raise ValueError(f"at most {META_KEYS} keys")
        for k, x in v.items():
            if not k or len(k) > 64 or (isinstance(x, str) and len(x) > META_VALUE):
                raise ValueError(f"keys up to 64 characters, text values up to {META_VALUE}")
        return v


class FeedbackIn(BaseModel):
    """A user's rating of a run's answer, sent by the application that started the run. The run is found by
    the application's message id (meta.message_id) or given directly."""
    message_id: str | None = Field(None, min_length=1, max_length=200)
    run_id: str | None = Field(None, max_length=40)
    rating: int = Field(ge=1, le=5)
    comment: str | None = Field(None, max_length=4000)
    source: str = Field("", max_length=50)


def feedback_out(f: dict[str, Any]) -> dict[str, Any]:
    at = f.get("created_at")
    return {**f, "created_at": at.isoformat() if hasattr(at, "isoformat") else at}


class ReviewIn(BaseModel):
    approve: bool
    answer: str | None = Field(None, max_length=20000)
    comment: str | None = Field(None, max_length=2000)


def step_out(s: graph.Step) -> dict[str, Any]:
    return {k: getattr(s, k) for k in ("node_id", "kind", "label", "status", "seq", "input", "output", "note", "chosen", "job_id", "attempts", "started_at", "finished_at")}


def run_out(r: dict[str, Any], steps: dict[str, graph.Step] | None = None) -> dict[str, Any]:
    out = {k: r.get(k) for k in ("id", "workflow_id", "workflow_name", "version", "trigger", "input", "question", "status", "answer", "error", "fallback_used", "agent_jobs", "created_by", "created_at", "started_at", "finished_at")}
    out["meta"] = r.get("meta") or {}
    out["grounding"] = r.get("grounding")  # measured in code when the run succeeded (grounding.py); None otherwise
    if "path" in r:  # list: [node id, status, seq] per step, in run order
        out["path"] = r.get("path") or []
    if "rating" in r:  # list: the latest rating an application's user gave the answer, or None
        out["rating"] = r.get("rating")
    if steps is not None:
        out["context"] = r.get("context")
        out["cfg"] = r.get("cfg")
        order = sorted(steps.values(), key=lambda s: (s.seq is None, s.seq if s.seq is not None else 0, s.node_id))
        out["steps"] = [step_out(s) for s in order]
        out["outcome"] = graph.outcome(r.get("cfg") or {}, steps)
    return out


DATA_MAX_TOOLS = 60
DATA_MAX_CHARS = 60_000


async def run_data(st: Any, steps: dict[str, graph.Step]) -> dict[str, Any]:
    """The data the run's agents worked from (?include=data): each finished agent step's successful
    tool calls, read from its KAP trace. An application draws charts from these, not from the text.
    ready is False while a trace is still being linked; ask again a moment later."""
    out, ready, n = [], True, 0
    for s in sorted(steps.values(), key=lambda s: (s.seq is None, s.seq or 0)):
        if s.kind not in ("agent", "aggregate") or s.status != "done" or not s.job_id:
            continue
        d = await st.job_data(s.job_id)
        ready = ready and d["ready"]
        tools = []
        for t in d["tools"]:
            if n >= DATA_MAX_TOOLS:
                break
            if len(json.dumps(t, default=str)) > DATA_MAX_CHARS:
                t = {**t, "output": None, "truncated": True}
            tools.append(t)
            n += 1
        out.append({"step": s.node_id, "label": s.label, "job_id": s.job_id, "ready": d["ready"], "tools": tools})
    return {"ready": ready, "steps": out}


KEEPALIVE_S = 10.0
EVENTS_MAX_S = 600.0


def sse(event: str, data: Any) -> str:
    return f"event: {event}\ndata: {json.dumps(data, ensure_ascii=False, default=str)}\n\n"


async def event_stream(st: Any, tid: str, run: dict[str, Any]) -> AsyncIterator[str]:
    """The frames of GET …/workflow-runs/{id}/events (see run_events)."""
    rid = run["id"]
    if run["status"] not in ACTIVE:
        yield sse("run", run_out(run, await st.steps(rid)))
        yield sse("end", {"status": run["status"]})
        return
    async with st.subscribe(rid) as events:
        yield sse("run", run_out(run, await st.steps(rid)))  # subscribed first, then the state: nothing is missed between the two
        started = asyncio.get_running_loop().time()
        while asyncio.get_running_loop().time() - started < EVENTS_MAX_S:
            try:
                ev = await asyncio.wait_for(events.get(), KEEPALIVE_S)
            except asyncio.TimeoutError:
                current = await st.get_run(tid, rid)  # a missed end (the notify lost): the stored run decides
                if current is None or current["status"] not in ACTIVE:
                    yield sse("end", {"status": (current or {}).get("status") or "unknown"})
                    return
                yield ": keep-alive\n\n"
                continue
            name = str(ev.pop("ev", "") or "message")
            ev.pop("run", None)
            yield sse(name, ev)
            if name == "end":
                return


def wf_out(w: dict[str, Any]) -> dict[str, Any]:
    return {"id": w["id"], "doc": w["doc"], "last_run": w.get("last_run"), "created_at": w.get("created_at"), "updated_at": w.get("updated_at")}


def _page(items: list[Any], total: int, limit: int, offset: int) -> dict[str, Any]:
    return {"items": items, "total": total, "limit": limit, "offset": offset, "has_next": offset + len(items) < total}


def register(app: FastAPI, settings: Settings, require_key: Callable, err: Callable[..., HTTPException]) -> None:
    router = APIRouter(prefix="/api/t/{tenant_id}", dependencies=[Depends(require_key)])

    def tenant(tenant_id: str, request: Request) -> str:
        kap: KapClient = request.app.state.kap
        try:
            kap.tenant(tenant_id)
        except KeyError:
            raise err(404, "tenant_not_configured", "This tenant is not configured in the platform layer.")
        return tenant_id

    def store(request: Request) -> Any:
        return runner.SERVICES.store(request.app.state.pool)

    async def get_run(st: Any, tid: str, rid: str) -> dict[str, Any]:
        try:
            uuid.UUID(rid)
        except ValueError:
            raise err(404, "not_found", "No such workflow run.")
        r = await st.get_run(tid, rid)
        if r is None:
            raise err(404, "not_found", "No such workflow run.")
        return r

    # ------------------------------------------------------------ workflows
    @router.get("/workflows")
    async def list_workflows(tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        items = [wf_out(w) for w in await st.list_workflows(tid)]
        return _page(items, len(items), len(items), 0)

    @router.get("/platform-tools")
    async def list_platform_tools(tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        """The steps the platform runs itself (tool steps of the designer): what each does, its settings, and
        the workflows that use it. For the console's Tools page."""
        items = tooldocs.listing(await st.list_workflows(tid))
        return _page(items, len(items), len(items), 0)

    @router.get("/workflows/{wf_id}")
    async def read_workflow(wf_id: str, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        w = await st.get_workflow(tid, wf_id)
        if w is None:
            raise err(404, "not_found", "No such workflow.")
        return wf_out(w)

    @router.put("/workflows/{wf_id}")
    async def put_workflow(wf_id: str, body: DocIn, response: Response, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        if not re.match(WF_ID, wf_id):
            raise err(422, "validation_error", "Workflow ID: lower-case letters, digits and underscores (3–41 characters, starting with a letter).")
        doc = {k: v for k, v in body.doc.items() if k != "id"}
        if not isinstance(doc.get("vers"), list) or not doc["vers"]:
            raise err(422, "validation_error", "doc.vers: a workflow needs at least one version.")
        if len(json.dumps(doc, default=str)) > DOC_MAX:
            raise err(422, "validation_error", "The workflow is too large.")
        created = await st.put_workflow(tid, wf_id, doc)
        response.status_code = 201 if created else 200
        return wf_out(await st.get_workflow(tid, wf_id))

    @router.delete("/workflows/{wf_id}", status_code=204)
    async def delete_workflow(wf_id: str, tid: str = Depends(tenant), st: Any = Depends(store)) -> Response:
        await st.delete_workflow(tid, wf_id)
        return Response(status_code=204)

    # ------------------------------------------------------------ runs
    @router.get("/workflow-runs")
    async def list_runs(
        workflow_id: str | None = None, trigger: str | None = Query(None, max_length=20), session_id: str | None = Query(None, max_length=200),
        job_id: str | None = Query(None, max_length=40),
        limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0), tid: str = Depends(tenant), st: Any = Depends(store),
    ) -> dict[str, Any]:
        if job_id is not None:  # the run one of whose steps is this KAP job
            try:
                job_id = str(uuid.UUID(job_id))
            except ValueError:
                return _page([], 0, limit, offset)
        items, total = await st.list_runs(tid, workflow_id, limit, offset, trigger, session_id, job_id)
        return _page([run_out(r) for r in items], total, limit, offset)

    @router.post("/workflow-runs", status_code=201)
    async def start_run(body: RunIn, request: Request, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        try:
            rid = await start.start_run(
                st, request.app.state.kap, request.app.state.pool, tid, body.workflow_id, body.input,
                version=body.version, cfg=body.cfg, trigger=body.trigger, created_by=body.created_by,
                context=body.context, meta=body.meta,
            )
        except start.StartRefused as exc:
            raise err(exc.status, exc.kind, exc.message, exc.data)
        return run_out(await get_run(st, tid, rid), await st.steps(rid))

    @router.get("/workflow-runs/feedback")
    async def list_feedback(limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0), tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        """Every rating the applications' users gave (newest first), each with the run it rates: the console's Feedback page."""
        items, total = await st.list_feedback(tid, limit, offset)
        return _page([feedback_out(f) for f in items], total, limit, offset)

    @router.get("/workflow-runs/{run_id}")
    async def read_run(run_id: str, include: str = "", tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        r = await get_run(st, tid, run_id)
        steps = await st.steps(run_id)
        out = run_out(r, steps)
        out["feedback"] = [feedback_out(f) for f in await st.feedback(run_id)]
        if "data" in include.split(","):
            out["outcome"]["data"] = await run_data(st, steps)
        return out

    @router.get("/workflow-runs/{run_id}/events")
    async def run_events(run_id: str, request: Request, tid: str = Depends(tenant), st: Any = Depends(store)) -> StreamingResponse:
        """The run as it happens, as Server-Sent Events: first `run` (its state now), then `step` (a step's
        status changed), `delta` (a piece of a streamed answer: step, label, text), `replace` (drop what was
        streamed: a retry or a rewrite follows) and `end` (the run finished: status), with a comment every
        few seconds to keep the connection open. An application shows the composer's words as they are
        written and still reads the finished run (GET …/{id}) for the answer, which is authoritative."""
        r = await get_run(st, tid, run_id)
        return StreamingResponse(event_stream(st, tid, r), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    @router.post("/workflow-runs/feedback", status_code=201)
    async def add_feedback(body: FeedbackIn, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        """An application's user rated a run's answer (Ask AI: "Was this answer useful?")."""
        if body.run_id:
            rid = (await get_run(st, tid, body.run_id))["id"]
        elif body.message_id:
            rid = await st.run_for_message(tid, body.message_id)
            if rid is None:
                raise err(404, "not_found", "No workflow run for this message.")
        else:
            raise err(422, "validation_error", "Give the run (run_id) or the application's message (message_id).")
        comment = (body.comment or "").strip() or None
        f = await st.add_feedback(tid, rid, {"rating": body.rating, "comment": comment, "source": body.source.strip(), "message_id": body.message_id})
        return feedback_out(f)

    @router.post("/workflow-runs/{run_id}/cancel")
    async def cancel_run(run_id: str, request: Request, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        r = await get_run(st, tid, run_id)
        await runner.cancel_run(st, request.app.state.kap, r)  # its KAP jobs too
        return run_out(await get_run(st, tid, run_id), await st.steps(run_id))

    @router.post("/workflow-runs/{run_id}/steps/{node_id}/review")
    async def review_step(run_id: str, node_id: str, body: ReviewIn, request: Request, tid: str = Depends(tenant), st: Any = Depends(store)) -> dict[str, Any]:
        r = await get_run(st, tid, run_id)
        steps = await st.steps(run_id)
        s = steps.get(node_id)
        if s is None:
            raise err(404, "not_found", "No such step in this run.")
        if s.status != "waiting" or r["status"] not in ACTIVE:
            raise err(409, "conflict", "This step is not waiting for a review.")
        now = datetime.now(timezone.utc)
        who = body.comment.strip() if body.comment else ""
        if body.approve:
            text = (body.answer or "").strip() or (s.input or "")
            if not text:
                raise err(422, "validation_error", "Write the answer to return.")
            note = "Approved" + (" with an edited answer" if body.answer and body.answer.strip() != (s.input or "").strip() else "") + (f": {who}" if who else "")
            await st.update_step(run_id, node_id, {"status": "done", "output": text, "note": note, "finished_at": now})
        else:
            await st.update_step(run_id, node_id, {"status": "failed", "note": "Rejected" + (f": {who}" if who else ""), "finished_at": now})
        await runner.enqueue_tick(request.app.state.pool, r, f"review:{node_id}:{now.timestamp():.0f}")
        return run_out(await get_run(st, tid, run_id), await st.steps(run_id))

    app.include_router(router)
