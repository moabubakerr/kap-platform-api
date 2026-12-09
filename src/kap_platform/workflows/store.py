"""Reads and writes for wf_workflow, wf_run and wf_step.

`WfStore` is the only class touching SQL here, so tests can swap in an
in-memory store with the same methods.
"""
from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import asyncpg

from .. import queue
from .. import store as kap_store
from ..pgsource.secrets import SecretBox
from ..pgsource.source import SourceParams, open_source
from ..traces.build import Trace, build_trace
from .graph import Step

log = logging.getLogger(__name__)

ACTIVE = ("queued", "running", "waiting")
EVENTS_CHANNEL = "wf_run_events"
NOTIFY_MAX = 7800
RUN_FIELDS = ("status", "answer", "error", "fallback_used", "agent_jobs", "polls", "started_at", "finished_at", "question", "grounding")
STEP_FIELDS = ("status", "seq", "input", "output", "note", "chosen", "job_id", "attempts", "started_at", "finished_at")

_RUN_SELECT = """
select id::text, tenant_id::text, workflow_id, workflow_name, version, trigger, input, question, context, meta, cfg, agents, status, answer, error,
       fallback_used, agent_jobs, polls, created_by, created_at, started_at, finished_at, grounding
  from wf_run
"""
_STEP_SELECT = """
select node_id, kind, label, status, seq, input, output, note, chosen, job_id::text, attempts, started_at, finished_at
  from wf_step
"""


def _set_clause(fields: dict[str, Any], allowed: tuple[str, ...], start: int) -> tuple[str, list[Any]]:
    parts, args = [], []
    for k, v in fields.items():
        if k not in allowed:
            raise ValueError(f"unknown field {k}")
        args.append(v)
        parts.append(f"{k} = ${start + len(args) - 1}")
    return ", ".join(parts), args


def step_of(r: Any) -> Step:
    d = dict(r)
    return Step(**{k: d.get(k) for k in ("node_id", "kind", "label", "status", "output", "note", "chosen", "seq", "job_id", "attempts", "input", "started_at", "finished_at")})


class WfStore:
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

    # ------------------------------------------------------------ workflows
    async def list_workflows(self, tenant_id: str) -> list[dict[str, Any]]:
        rows = await self.pool.fetch(
            """select w.id, w.doc, w.created_at, w.updated_at,
                      (select jsonb_build_object('id', r.id, 'status', r.status, 'version', r.version, 'created_at', r.created_at, 'finished_at', r.finished_at)
                         from wf_run r where r.tenant_id = w.tenant_id and r.workflow_id = w.id order by r.created_at desc limit 1) as last_run
                 from wf_workflow w where w.tenant_id = $1 order by w.id""",
            tenant_id,
        )
        return [dict(r) for r in rows]

    async def get_workflow(self, tenant_id: str, wf_id: str) -> dict[str, Any] | None:
        r = await self.pool.fetchrow("select id, doc, created_at, updated_at from wf_workflow where tenant_id = $1 and id = $2", tenant_id, wf_id)
        return dict(r) if r else None

    async def put_workflow(self, tenant_id: str, wf_id: str, doc: dict[str, Any]) -> bool:
        """Insert or replace. True when it was created."""
        r = await self.pool.fetchrow(
            """insert into wf_workflow (tenant_id, id, doc) values ($1, $2, $3)
               on conflict (tenant_id, id) do update set doc = excluded.doc, updated_at = now()
               returning (xmax = 0) as created""",
            tenant_id, wf_id, doc,
        )
        return bool(r["created"])

    async def delete_workflow(self, tenant_id: str, wf_id: str) -> None:
        await self.pool.execute("delete from wf_workflow where tenant_id = $1 and id = $2", tenant_id, wf_id)

    # ------------------------------------------------------------ runs
    async def create_run(self, tenant_id: str, fields: dict[str, Any], steps: list[Step]) -> str:
        async with self.pool.acquire() as conn, conn.transaction():
            run_id = await conn.fetchval(
                """insert into wf_run (tenant_id, workflow_id, workflow_name, version, trigger, input, context, meta, cfg, agents, created_by)
                   values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) returning id::text""",
                tenant_id, fields["workflow_id"], fields.get("workflow_name"), fields["version"], fields.get("trigger") or "test",
                fields["input"], fields.get("context"), fields.get("meta") or {}, fields["cfg"], fields.get("agents") or {}, fields.get("created_by"),
            )
            for s in steps:
                await conn.execute("insert into wf_step (run_id, node_id, kind, label) values ($1, $2, $3, $4)", run_id, s.node_id, s.kind, s.label)
            return run_id

    async def get_run(self, tenant_id: str | None, run_id: str) -> dict[str, Any] | None:
        r = await self.pool.fetchrow(_RUN_SELECT + " where id = $1 and ($2::uuid is null or tenant_id = $2)", run_id, tenant_id)
        return dict(r) if r else None

    async def list_runs(
        self, tenant_id: str, workflow_id: str | None, limit: int, offset: int, trigger: str | None = None, session_id: str | None = None,
        job_id: str | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        rows = await self.pool.fetch(
            "select count(*) over () as total, "
            "(select jsonb_agg(jsonb_build_array(s.node_id, s.status, s.seq) order by s.seq nulls last, s.node_id) from wf_step s where s.run_id = wf_run.id) as path, "
            "(select f.rating from wf_feedback f where f.run_id = wf_run.id order by f.created_at desc limit 1) as rating, "
            + _RUN_SELECT.strip().removeprefix("select ")
            + " where tenant_id = $1 and ($2::text is null or workflow_id = $2) and ($5::text is null or trigger = $5)"
            " and ($6::text is null or meta->>'session_id' = $6)"
            " and ($7::uuid is null or exists (select 1 from wf_step j where j.run_id = wf_run.id and j.job_id = $7::uuid))"
            " order by created_at desc limit $3 offset $4",
            tenant_id, workflow_id, limit, offset, trigger, session_id, job_id,
        )
        total = rows[0]["total"] if rows else 0
        return [{k: v for k, v in dict(r).items() if k != "total"} for r in rows], total

    async def update_run(self, run_id: str, fields: dict[str, Any]) -> None:
        if not fields:
            return
        clause, args = _set_clause(fields, RUN_FIELDS, 2)
        await self.pool.execute(f"update wf_run set {clause} where id = $1", run_id, *args)

    async def try_lease(self, run_id: str, seconds: float) -> bool:
        """Take the run for one tick (False when another tick holds it)."""
        r = await self.pool.fetchval(
            """update wf_run set ticking_until = now() + make_interval(secs => $2)
                where id = $1 and (ticking_until is null or ticking_until < now()) returning 1""",
            run_id, float(seconds),
        )
        return r is not None

    async def release(self, run_id: str) -> None:
        await self.pool.execute("update wf_run set ticking_until = null where id = $1", run_id)

    async def active_run_for_job(self, job_id: str) -> dict[str, Any] | None:
        """The active run whose running step waits on this KAP job ({id, tenant_id}), if any."""
        r = await self.pool.fetchrow(
            """select r.id::text as id, r.tenant_id::text as tenant_id
                 from wf_step s join wf_run r on r.id = s.run_id
                where s.job_id::text = $1 and s.status = 'running' and r.status = any($2::text[]) limit 1""",
            job_id, list(ACTIVE),
        )
        return dict(r) if r else None

    # ------------------------------------------------------------ steps
    async def steps(self, run_id: str) -> dict[str, Step]:
        rows = await self.pool.fetch(_STEP_SELECT + " where run_id = $1", run_id)
        return {r["node_id"]: step_of(r) for r in rows}

    async def update_step(self, run_id: str, node_id: str, fields: dict[str, Any]) -> None:
        if not fields:
            return
        clause, args = _set_clause(fields, STEP_FIELDS, 3)
        await self.pool.execute(f"update wf_step set {clause} where run_id = $1 and node_id = $2", run_id, node_id, *args)

    # ------------------------------------------------------------ mirrored KAP jobs and traces (top-level store)
    async def mirror_job(self, tenant_id: str, agent: dict[str, Any], job: dict[str, Any]) -> None:
        if await kap_store.upsert_kap_job(self.pool, tenant_id, agent, job):
            await queue.enqueue(self.pool, "link_trace", {"job_id": job["id"]}, tenant_id=tenant_id, idempotency_key=f"link:{job['id']}")

    async def job_data(self, job_id: str) -> dict[str, Any]:
        """The successful tool calls of a KAP job, from its trace: {ready, tools: [{tool, input, output}]}.
        ready is False while the job's model calls are not linked yet (a few seconds after it ends)."""
        job = await kap_store.get_job(self.pool, job_id)
        if job is None or job.get("trace_status") in (None, "pending"):
            return {"ready": False, "tools": []}
        t = await self.trace(job_id)
        tools = [{"tool": s.name, "input": s.input, "output": s.output} for s in (t.steps if t else []) if s.kind == "tool" and s.status == "ok"]
        return {"ready": True, "tools": tools}

    async def latest_prompt(self, tenant_id: str, agent: str) -> tuple[int, str] | None:
        """(version, text) of the agent's newest prompt in the platform's prompt history, or None."""
        row = await self.pool.fetchrow(
            "select n, text from prompt_version where tenant_id = $1 and agent = $2 order by n desc limit 1", tenant_id, agent.strip().lower())
        return (row["n"], row["text"]) if row else None

    async def run_for_message(self, tenant_id: str, message_id: str) -> str | None:
        """The newest run an application started for this message (its meta.message_id), or None."""
        return await self.pool.fetchval(
            "select id::text from wf_run where tenant_id = $1 and meta->>'message_id' = $2 order by created_at desc limit 1", tenant_id, message_id)

    async def add_feedback(self, tenant_id: str, run_id: str, fields: dict[str, Any]) -> dict[str, Any]:
        row = await self.pool.fetchrow(
            """insert into wf_feedback (tenant_id, run_id, rating, comment, source, message_id) values ($1, $2, $3, $4, $5, $6)
               returning id::text, run_id::text, rating, comment, source, message_id, created_at""",
            tenant_id, run_id, fields["rating"], fields.get("comment"), fields.get("source") or "", fields.get("message_id"))
        return dict(row)

    async def feedback(self, run_id: str) -> list[dict[str, Any]]:
        rows = await self.pool.fetch(
            "select id::text, run_id::text, rating, comment, source, message_id, created_at from wf_feedback where run_id = $1 order by created_at desc", run_id)
        return [dict(r) for r in rows]

    async def list_feedback(self, tenant_id: str, limit: int, offset: int) -> tuple[list[dict[str, Any]], int]:
        """Every rating in the tenant, newest first, with the run it rates (workflow, version, question, answer)."""
        rows = await self.pool.fetch(
            """select count(*) over () as total, f.id::text, f.run_id::text, f.rating, f.comment, f.source, f.message_id, f.created_at,
                      r.workflow_id, r.workflow_name, r.version, r.input, r.question, r.answer, r.status as run_status, r.meta
                 from wf_feedback f join wf_run r on r.id = f.run_id
                where f.tenant_id = $1 order by f.created_at desc limit $2 offset $3""",
            tenant_id, limit, offset)
        return [{k: v for k, v in dict(r).items() if k != "total"} for r in rows], (rows[0]["total"] if rows else 0)

    async def catalogue_by_names(self, tenant_id: str, source_name: str, secret_key: str, names: list[str]) -> list[dict[str, Any]] | None:
        """SCEAI's catalogue rows whose English name is one of these (any case), through the PostgreSQL source of
        that name. None when no such source exists."""
        params = await self._source_params(tenant_id, source_name, secret_key)
        if params is None:
            return None
        async with open_source(params) as session:
            rows = await session.fetch(
                """select indicator_detail_id, published_detail_id, name_en, unit_en, unit_ar, format, definition_en, definition_ar,
                          is_published, is_main
                     from indicator_details where lower(name_en) = any($1::text[])""",
                [n.strip().lower() for n in names])
        return [dict(r) for r in rows]

    async def published_changes(self, tenant_id: str, source_name: str, secret_key: str, detail_ids: list[str]) -> list[dict[str, Any]] | None:
        """SCEAI's own published changes (published_data_points: year-on-year and period-on-period, in % and in
        points) of these published details, for Qatar (blank country). None when no such source exists."""
        params = await self._source_params(tenant_id, source_name, secret_key)
        if params is None:
            return None
        async with open_source(params) as session:
            rows = await session.fetch(
                """select lower(published_indicator_detail_id) as detail_id, period_date::text as period, granularity,
                          monthly_mom_percent, monthly_mom_pp, monthly_yoy_percent, monthly_yoy_pp,
                          quarterly_qoq_percent, quarterly_qoq_pp, quarterly_yoy_percent, quarterly_yoy_pp,
                          yearly_yoy_percent, yearly_yoy_pp
                     from published_data_points
                    where lower(published_indicator_detail_id) = any($1::text[]) and coalesce(nullif(trim(country_en), ''), 'Qatar') = 'Qatar'""",
                [d.lower() for d in detail_ids])
        return [dict(r) for r in rows]

    async def _source_params(self, tenant_id: str, source_name: str, secret_key: str) -> SourceParams | None:
        src = await self.pool.fetchrow(
            "select host, port, database, username, password_enc, sslmode from pg_source where tenant_id = $1 and name = $2", tenant_id, source_name)
        if src is None:
            return None
        password = SecretBox(secret_key).decrypt(src["password_enc"]) if src["password_enc"] else None
        return SourceParams(src["host"], int(src["port"]), src["database"], src["username"], password, src["sslmode"])

    async def catalogue_rows(self, tenant_id: str, source_name: str, secret_key: str, detail_ids: list[str]) -> list[dict[str, Any]] | None:
        """SCEAI's catalogue rows (indicator_details) for these detail ids, read through the tenant's PostgreSQL
        source of that name (read-only session, the export's timeouts). None when no such source exists."""
        params = await self._source_params(tenant_id, source_name, secret_key)
        if params is None:
            return None
        async with open_source(params) as session:
            rows = await session.fetch(
                """select indicator_detail_id, published_detail_id, unit_en, unit_ar, format, definition_en, definition_ar
                     from indicator_details
                    where lower(indicator_detail_id) = any($1::text[]) or lower(published_detail_id) = any($1::text[])""",
                [d.lower() for d in detail_ids])
        return [dict(r) for r in rows]

    # ------------------------------------------------------------ live events of a run (pg_notify)
    async def publish(self, run_id: str, event: dict[str, Any]) -> None:
        """Tell whoever follows the run (GET …/workflow-runs/{id}/events) what just happened: a step's status,
        a piece of a streamed answer. NOTIFY payloads are small (8 kB): text is cut, never split."""
        body = {**event, "run": run_id}
        text = json.dumps(body, ensure_ascii=False)
        if len(text.encode("utf-8")) > NOTIFY_MAX and isinstance(body.get("text"), str):
            body["text"] = body["text"][:NOTIFY_MAX // 4]
            text = json.dumps(body, ensure_ascii=False)
        try:
            await self.pool.execute("select pg_notify($1, $2)", EVENTS_CHANNEL, text)
        except Exception as exc:  # a lost event never fails the run: the app polls the run as well
            log.warning("event of run %s not published: %s", run_id, exc)

    @asynccontextmanager
    async def subscribe(self, run_id: str) -> AsyncIterator[asyncio.Queue]:
        """A queue that receives the run's events as they are published, for as long as the block runs
        (one listening connection from the pool)."""
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

        def on_notify(_conn: Any, _pid: Any, _channel: Any, payload: str) -> None:
            try:
                ev = json.loads(payload)
            except ValueError:
                return
            if isinstance(ev, dict) and ev.get("run") == run_id:
                q.put_nowait(ev)

        conn = await self.pool.acquire()
        try:
            await conn.add_listener(EVENTS_CHANNEL, on_notify)
            try:
                yield q
            finally:
                await conn.remove_listener(EVENTS_CHANNEL, on_notify)
        finally:
            await self.pool.release(conn)

    async def trace(self, job_id: str) -> Trace | None:
        job = await kap_store.get_job(self.pool, job_id)
        if job is None:
            return None
        calls = await kap_store.calls_for_job(self.pool, job_id)
        return build_trace(job_id, job["created_at"], job["running_at"], job["finished_at"], calls)
