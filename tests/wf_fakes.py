"""In-memory stand-ins for workflows: store, KAP (agents + jobs), model server."""
from __future__ import annotations

import asyncio
import copy
import json
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

from kap_platform.kap.client import KapError
from kap_platform.workflows.graph import Step

from pg_fakes import SBX

AGENTS = {"ind_agent": "aaaaaaaa-0000-4000-8000-0000000000a1", "doc_agent": "aaaaaaaa-0000-4000-8000-0000000000a2", "writer": "aaaaaaaa-0000-4000-8000-0000000000a3"}


def now() -> datetime:
    return datetime.now(timezone.utc)


class MemoryWfStore:
    def __init__(self, db: dict[str, Any]):
        self.db = db
        for k in ("wfs", "runs", "steps", "mirrored", "leases"):
            db.setdefault(k, [] if k == "mirrored" else {})

    async def list_workflows(self, tenant_id):
        return [{**copy.deepcopy(w), "last_run": None} for (t, _), w in sorted(self.db["wfs"].items()) if t == tenant_id]

    async def get_workflow(self, tenant_id, wf_id):
        w = self.db["wfs"].get((tenant_id, wf_id))
        return copy.deepcopy(w) if w else None

    async def put_workflow(self, tenant_id, wf_id, doc):
        created = (tenant_id, wf_id) not in self.db["wfs"]
        prev = self.db["wfs"].get((tenant_id, wf_id))
        self.db["wfs"][(tenant_id, wf_id)] = {"id": wf_id, "doc": copy.deepcopy(doc), "created_at": prev["created_at"] if prev else now(), "updated_at": now()}
        return created

    async def delete_workflow(self, tenant_id, wf_id):
        self.db["wfs"].pop((tenant_id, wf_id), None)

    async def create_run(self, tenant_id, fields, steps):
        rid = str(uuid.uuid4())
        self.db["runs"][rid] = {"id": rid, "tenant_id": tenant_id, "workflow_id": fields["workflow_id"], "workflow_name": fields.get("workflow_name"), "version": fields["version"],
                                "trigger": fields.get("trigger") or "test", "input": fields["input"], "question": None, "context": fields.get("context"), "meta": dict(fields.get("meta") or {}),
                                "cfg": copy.deepcopy(fields["cfg"]), "agents": dict(fields.get("agents") or {}),
                                "status": "queued", "answer": None, "error": None, "fallback_used": False, "agent_jobs": 0, "polls": 0, "created_by": fields.get("created_by"),
                                "created_at": now(), "started_at": None, "finished_at": None}
        self.db["steps"][rid] = {s.node_id: copy.deepcopy(s) for s in steps}
        return rid

    async def get_run(self, tenant_id, run_id):
        r = self.db["runs"].get(run_id)
        return copy.deepcopy(r) if r and (tenant_id is None or r["tenant_id"] == tenant_id) else None

    async def list_runs(self, tenant_id, workflow_id, limit, offset, trigger=None, session_id=None, job_id=None):
        rs = sorted((r for r in self.db["runs"].values() if r["tenant_id"] == tenant_id and (workflow_id is None or r["workflow_id"] == workflow_id)
                     and (trigger is None or r["trigger"] == trigger) and (session_id is None or (r.get("meta") or {}).get("session_id") == session_id)
                     and (job_id is None or any(s.job_id == job_id for s in self.db["steps"][r["id"]].values()))),
                    key=lambda r: r["created_at"], reverse=True)
        out = []
        for r in rs[offset:offset + limit]:
            steps = sorted(self.db["steps"][r["id"]].values(), key=lambda s: (s.seq is None, s.seq or 0, s.node_id))
            rated = [f for f in self.db.get("feedback", []) if f["run_id"] == r["id"]]
            out.append({**copy.deepcopy(r), "path": [[s.node_id, s.status, s.seq] for s in steps], "rating": rated[-1]["rating"] if rated else None})
        return out, len(rs)

    async def update_run(self, run_id, fields):
        self.db["runs"][run_id].update(copy.deepcopy(fields))

    async def try_lease(self, run_id, seconds):
        if self.db["leases"].get(run_id):
            return False
        self.db["leases"][run_id] = True
        return True

    async def release(self, run_id):
        self.db["leases"].pop(run_id, None)

    async def active_run_for_job(self, job_id):
        for rid, steps in self.db["steps"].items():
            r = self.db["runs"][rid]
            if r["status"] in ("queued", "running", "waiting") and any(s.job_id == job_id and s.status == "running" for s in steps.values()):
                return {"id": rid, "tenant_id": r["tenant_id"]}
        return None

    async def steps(self, run_id):
        return copy.deepcopy(self.db["steps"][run_id])

    async def update_step(self, run_id, node_id, fields):
        s: Step = self.db["steps"][run_id][node_id]
        for k, v in copy.deepcopy(fields).items():
            setattr(s, k, v)

    async def mirror_job(self, tenant_id, agent, job):
        self.db["mirrored"].append((job["id"], agent.get("name")))

    async def trace(self, job_id):
        return None

    async def run_for_message(self, tenant_id, message_id):
        rs = [r for r in self.db["runs"].values() if r["tenant_id"] == tenant_id and (r.get("meta") or {}).get("message_id") == message_id]
        return max(rs, key=lambda r: r["created_at"])["id"] if rs else None

    async def add_feedback(self, tenant_id, run_id, fields):
        f = {"id": str(uuid.uuid4()), "run_id": run_id, "rating": fields["rating"], "comment": fields.get("comment"), "source": fields.get("source") or "",
             "message_id": fields.get("message_id"), "created_at": now()}
        self.db.setdefault("feedback", []).append(f)
        return copy.deepcopy(f)

    async def feedback(self, run_id):
        return [copy.deepcopy(f) for f in reversed(self.db.get("feedback", [])) if f["run_id"] == run_id]

    async def list_feedback(self, tenant_id, limit, offset):
        fs = [f for f in reversed(self.db.get("feedback", [])) if self.db["runs"][f["run_id"]]["tenant_id"] == tenant_id]
        out = []
        for f in fs[offset:offset + limit]:
            r = self.db["runs"][f["run_id"]]
            out.append({**copy.deepcopy(f), **{k: copy.deepcopy(r.get(k)) for k in ("workflow_id", "workflow_name", "version", "input", "question", "answer", "meta")},
                        "run_status": r["status"]})
        return out, len(fs)

    async def published_changes(self, tenant_id, source_name, secret_key, detail_ids):
        return [r for r in self.db.get("published", []) if r["detail_id"] in detail_ids]

    async def catalogue_by_names(self, tenant_id, source_name, secret_key, names):
        rows = self.db.setdefault("catalogue", {}).get(source_name)
        if isinstance(rows, Exception):
            raise rows
        if rows is None:
            return None
        wanted = {n.strip().lower() for n in names}
        return [r for r in rows if str(r.get("name_en") or "").lower() in wanted]

    async def catalogue_rows(self, tenant_id, source_name, secret_key, detail_ids):
        """db["catalogue"]: {source name: rows, or an exception to raise}; a missing name = no such source."""
        rows = self.db.setdefault("catalogue", {}).get(source_name)
        if isinstance(rows, Exception):
            raise rows
        if rows is None:
            return None
        return [r for r in rows if str(r.get("indicator_detail_id")).lower() in detail_ids or str(r.get("published_detail_id")).lower() in detail_ids]

    async def latest_prompt(self, tenant_id, agent):
        versions = self.db.setdefault("prompts", {}).get(agent.strip().lower()) or []
        return (len(versions), versions[-1]) if versions else None

    async def job_data(self, job_id):
        return copy.deepcopy(self.db.setdefault("job_data", {}).get(job_id, {"ready": True, "tools": []}))

    async def publish(self, run_id, event):
        self.db.setdefault("events", []).append({**event, "run": run_id})
        for q in self.db.setdefault("subscribers", {}).get(run_id, []):
            q.put_nowait({**event, "run": run_id})

    @asynccontextmanager
    async def subscribe(self, run_id):
        q: asyncio.Queue = asyncio.Queue()
        self.db.setdefault("subscribers", {}).setdefault(run_id, []).append(q)
        try:
            yield q
        finally:
            self.db["subscribers"][run_id].remove(q)


class FakeWfKap:
    def __init__(self):
        self.jobs: dict[str, dict[str, Any]] = {}
        self.order: list[str] = []
        self.busy = 0  # next N submits answer 429
        self.collections = {"askai_indicators": "cccccccc-0000-4000-8000-0000000000c1"}
        self.observations: dict[str, list[dict[str, Any]]] = {}  # external_id → KAP observations
        self.observation_calls: list[tuple[str, str]] = []

    async def collection_id(self, tenant_id, name):
        return self.collections.get(name)

    async def indicator_observations(self, tenant_id, collection_id, external_id, max_items=2000):
        self.observation_calls.append((collection_id, external_id))
        return copy.deepcopy(self.observations.get(external_id, []))

    def tenant(self, tenant_id):
        if tenant_id != SBX:
            raise KeyError(tenant_id)
        return tenant_id

    async def aclose(self):
        pass

    async def list_agents(self, tenant_id):
        return [{"id": i, "name": n} for n, i in AGENTS.items()]

    async def submit_agent_job(self, tenant_id, agent_id, *, user_prompt=None, payload=None, callback_url=None, callback_headers=None):
        if self.busy:
            self.busy -= 1
            raise KapError(429, {"type": "rate_limited", "message": "busy"})
        name = next(n for n, i in AGENTS.items() if i == agent_id)
        jid = str(uuid.uuid4())
        self.jobs[jid] = {"id": jid, "agent_id": agent_id, "agent": name, "status": "waiting", "user_prompt": user_prompt, "result": None, "error": None, "created_at": now().isoformat(),
                          "running_at": None, "finished_at": None, "callback_url": callback_url}
        self.order.append(jid)
        return copy.deepcopy(self.jobs[jid])

    async def get_agent_job(self, tenant_id, agent_id, job_id):
        return copy.deepcopy(self.jobs[job_id])

    async def cancel_agent_job(self, tenant_id, agent_id, job_id):
        if self.jobs[job_id]["status"] in ("waiting", "running"):
            self.jobs[job_id].update(status="cancelled", finished_at=now().isoformat())

    def open_jobs(self, agent: str | None = None):
        return [self.jobs[j] for j in self.order if self.jobs[j]["status"] == "waiting" and (agent is None or self.jobs[j]["agent"] == agent)]

    def finish(self, agent: str, result: str | None, status: str = "succeeded", error: str | None = None) -> dict[str, Any]:
        job = self.open_jobs(agent)[0]
        job.update(status=status, result=result, error=error, running_at=now().isoformat(), finished_at=now().isoformat())
        return job


class FakeModel:
    """Replies by the kind of question: routing (system mentions 'route') or checking."""

    def __init__(self, route: int = 1, check: bool = True, reason: str = "ok"):
        self.route, self.check, self.reason = route, check, reason
        self.agent_reply: Any = "Written by the model."
        self.rewrite_to: str | None = None
        self.calls: list[list[dict[str, str]]] = []

    async def complete(self, messages, max_tokens=400):
        self.calls.append(messages)
        system = messages[0]["content"]
        if "You route a request" in system:
            return json.dumps({"route": self.route, "reason": self.reason})
        if "You rewrite the user's current message" in system:  # the router's standalone question
            return self.rewrite_to or messages[1]["content"].split("CURRENT MESSAGE:\n", 1)[-1]
        if "You check an answer" in system:
            return json.dumps({"pass": self.check, "reason": self.reason})
        # an agent step run on the platform: its saved prompt is the system message; a list = one reply per call
        reply = self.agent_reply.pop(0) if isinstance(self.agent_reply, list) else self.agent_reply
        if isinstance(reply, Exception):
            raise reply
        return reply

    async def stream(self, messages, max_tokens=400):
        """The agent reply in pieces of one word (as the real server streams tokens)."""
        text = await self.complete(messages, max_tokens)
        self.streamed = getattr(self, "streamed", 0) + 1
        for i, word in enumerate(text.split(" ")):
            yield (" " if i else "") + word

    async def aclose(self):
        pass
