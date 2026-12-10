"""Workflow runs on the job queue.

  wf_tick  {run_id, wake?}  one tick of a run (a new delayed job each time, no sleeping); wake: enqueued
                     at once when a KAP job of the run calls back (it does not schedule the next tick)
                     1. follow the KAP jobs of running agent steps (retries, step time-outs)
                     2. human steps past their time limit
                     3. start every step that became ready; platform steps (router,
                        validator, fallback, output, platform tools such as the
                        indicator series) finish at once, agent steps
                        submit a KAP job (with our callback, so it is traced)
                     4. decide whether the run finished

Step settings from the designer that are honoured:
  agent / aggregator  timeout, retries, onErr (Use the failure path | Continue without this result | Stop the workflow)
  agent               run = "platform": one model call with the agent's newest saved prompt (prompt history), no KAP
                      job and no wait in KAP's queue — only for agents without tools; max_tokens (default 1000);
                      lang = "request": reply in the current message's language (Arabic or English, from its letters);
                      stream = 1: the reply is published in pieces while it is written (GET …/workflow-runs/{id}/events)
  aggregator          merge (Merge all results → the aggregator agent combines | First successful result), wait
  router              by (Rule-based conditions → words of the conditions | an agent's name → the model decides), def,
                      rewrite (with a conversation so far: the message becomes a standalone question for every later
                      step), examples (lines "question => target node id", shown to the model)
  validator           check, onFail (Use the fallback | Stop and return an explanation), rewrite (times a failed answer
                      goes back, with the reason, to the platform agent step that wrote it; default 0)
  tool (indicator_series)  collection (KAP collection name, default askai_indicators), max (newest values kept)
  tool (rewrite_question)  with a conversation so far, the message as a standalone question for every later step
  tool (indicator_details) source (the platform's PostgreSQL source holding SCEAI's catalogue, default scai_indicators)
  tool (indicator_choice)  wait (how long to wait for the data step's trace, default 8 s): "Did you mean?"
  human review        tl, late (Reject the result | Escalate… → keeps waiting; escalation is not available)
  fallback            action (Return a template answer | Hand over to a human reviewer | Stop …), text,
                      facts = 1 (the template is written from the data step's facts when there are any)
  workflow            limits.dur (automatic steps only), limits.steps (KAP jobs), onErr
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Mapping

from .. import queue
from ..config import Settings
from ..evals.judge import Judge
from ..evals.runner import callback, evidence_of
from ..evals.score import answer_text
from ..kap.client import KapClient, KapError
from . import choice, decide, details, graph, grounding, overview, series, template
from .graph import Step
from .store import ACTIVE, WfStore

log = logging.getLogger(__name__)

TERMINAL = ("succeeded", "failed", "cancelled")
WAITING_POLL_S = 60
TEMPLATE = "No answer could be produced for this request. Please try again later or contact the team responsible."
STREAM_CHUNK = 24  # characters of a streamed reply published together (one NOTIFY each)
TRACE_WAIT_S = 8.0  # "Did you mean?": how long to wait for the data step's trace before going on without it


class Services:
    def __init__(self, store_factory: Callable[[Any], Any] = WfStore, model_factory: Callable[[Settings], Any] = Judge):
        self.store_factory, self.model_factory = store_factory, model_factory

    def store(self, pool: Any) -> Any:
        return self.store_factory(pool)

    def model(self, settings: Settings) -> Any:
        return self.model_factory(settings)


SERVICES = Services()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _ts(v: Any) -> datetime | None:
    if v is None or isinstance(v, datetime):
        return v
    return datetime.fromisoformat(str(v).replace("Z", "+00:00"))


async def cancel_run(st: Any, kap: Any, run: Mapping[str, Any], why: str = "Cancelled") -> int:
    """Stop a run: its open steps are skipped, the run is cancelled, and the KAP jobs of its running
    agent steps are cancelled too (otherwise they stay in KAP's queue and delay everyone's questions).
    Returns how many KAP jobs were asked to stop. A KAP refusal is logged, never raised."""
    if run["status"] not in ACTIVE:
        return 0
    names = {n[0]: n[2] for n in graph.nodes_of(run.get("cfg") or {})}
    stopped = 0
    for s in (await st.steps(run["id"])).values():
        if s.status not in ("pending", "running", "waiting"):
            continue
        agent_id = (run.get("agents") or {}).get(names.get(s.node_id) or s.label)
        if s.status == "running" and s.job_id and agent_id:
            try:
                await kap.cancel_agent_job(run["tenant_id"], agent_id, s.job_id)
                stopped += 1
            except (KapError, KeyError) as exc:
                log.warning("could not cancel KAP job %s of run %s: %s", s.job_id, run["id"], exc)
        await st.update_step(run["id"], s.node_id, {"status": "skipped", "note": why})
    await st.update_run(run["id"], {"status": "cancelled", "error": why, "finished_at": _now()})
    return stopped


async def enqueue_tick(pool: Any, run: Mapping[str, Any], key: str, delay_s: float = 0) -> None:
    await queue.enqueue(
        pool, "wf_tick", {"run_id": run["id"]}, tenant_id=run["tenant_id"],
        run_after=_now() + timedelta(seconds=delay_s), idempotency_key=f"wftick:{run['id']}:{key}", max_attempts=3,
    )


class Stop(Exception):
    """The run ends now (failed), with this error and optional explanation answer."""

    def __init__(self, error: str, answer: str | None = None):
        super().__init__(error)
        self.error, self.answer = error, answer


class Tick:
    def __init__(self, st: Any, kap: KapClient, settings: Settings, run: dict[str, Any], steps: dict[str, Step]):
        self.st, self.kap, self.settings, self.run, self.steps = st, kap, settings, run, steps
        self.cfg: Mapping[str, Any] = run["cfg"]
        self.nodes = {n[0]: n for n in graph.nodes_of(self.cfg)}
        self.entry_id = next((n[0] for n in self.nodes.values() if n[1] == "entry"), "")
        self.run_fields: dict[str, Any] = {}
        self._model: Any = None
        self.deferred: set[str] = set()

    # ------------------------------------------------------------ helpers
    @property
    def tid(self) -> str:
        return self.run["tenant_id"]

    def p(self, nid: str) -> dict[str, str]:
        return graph.props(self.cfg, nid)

    async def model(self) -> Any:
        if self._model is None:
            self._model = SERVICES.model(self.settings)
        return self._model

    async def close(self) -> None:
        if self._model is not None:
            await self._model.aclose()

    async def set_step(self, nid: str, **fields: Any) -> None:
        s = self.steps[nid]
        for k, v in fields.items():
            setattr(s, k, v)
        await self.st.update_step(self.run["id"], nid, fields)
        if "status" in fields:  # whoever follows the run live (the app's stream) hears of it at once
            await self.publish({"ev": "step", "step": nid, "label": s.label, "kind": s.kind, "status": s.status, "note": s.note})

    async def publish(self, event: dict[str, Any]) -> None:
        await self.st.publish(self.run["id"], event)

    def next_seq(self) -> int:
        return max([s.seq for s in self.steps.values() if s.seq is not None] or [-1]) + 1

    async def finish_step(self, nid: str, output: str | None, note: str | None = None, **extra: Any) -> None:
        await self.set_step(nid, status="done", output=output, note=note, finished_at=_now(), **extra)

    async def fail_step(self, nid: str, reason: str, policy: str | None = None) -> None:
        """A step failed: continue, follow its failure path, or stop the run."""
        s = self.steps[nid]
        policy = policy or self.p(nid).get("onErr") or "Use the failure path"
        if policy == "Continue without this result":
            await self.finish_step(nid, None, f"Failed; continued without this result: {reason}")
            return
        await self.set_step(nid, status="failed", note=reason, finished_at=_now())
        if policy in ("Stop the workflow", "Stop and return an explanation") or not graph.failure_handled(self.cfg, nid):
            raise Stop(f"{s.label}: {reason}", self.explanation(f"{s.label}: {reason}"))

    def explanation(self, error: str) -> str | None:
        if (self.cfg.get("onErr") or "") == "Stop and return an explanation":
            return f"The request could not be completed. {error}"
        return None

    # ------------------------------------------------------------ 1. running agent steps
    async def follow(self, nid: str) -> None:
        s = self.steps[nid]
        try:
            job = await self.kap.get_agent_job(self.tid, self.run["agents"].get(self.nodes[nid][2]) or "", s.job_id)
        except KapError as exc:
            if exc.status in (403, 404):
                await self.fail_step(nid, f"KAP no longer returns job {s.job_id}.")
                return
            raise
        name = self.nodes[nid][2]
        await self.st.mirror_job(self.tid, {"id": self.run["agents"].get(name), "name": name}, job)
        status = job.get("status")
        if status == "succeeded":
            text = answer_text(job.get("result"))
            why_wrong = graph.wrong_language(self.run["input"], text) if text and self.p(nid).get("lang") == "request" else None
            if why_wrong:
                await self.retry_or_fail(nid, f"The reply was not in the user's language ({why_wrong}).")
                return
            if text:
                await self.finish_step(nid, text, f"KAP job {str(s.job_id)[:8]} answered")
            else:
                await self.retry_or_fail(nid, "The agent returned an empty answer.")
            return
        if status in TERMINAL:
            await self.retry_or_fail(nid, f"The KAP job {status}: {job.get('error') or 'no reason given'}")
            return
        limit = graph.seconds(self.p(nid).get("timeout"), 60)
        started = _ts(s.started_at)
        if started and _now() - started > timedelta(seconds=limit):
            # the job is given up: stop it in KAP too, or it still runs later and holds the tenant's slot
            await self.cancel_job(nid)
            await self.retry_or_fail(nid, f"No answer within the step's time limit ({self.p(nid).get('timeout') or '60 s'}).")

    async def cancel_job(self, nid: str) -> None:
        """Ask KAP to stop the step's job (waiting or running); a refusal is logged, never raised."""
        s = self.steps[nid]
        agent_id = self.run["agents"].get(self.nodes[nid][2])
        if not (s.job_id and agent_id):
            return
        try:
            await self.kap.cancel_agent_job(self.tid, agent_id, s.job_id)
        except (KapError, KeyError) as exc:
            log.warning("could not cancel KAP job %s of run %s: %s", s.job_id, self.run["id"], exc)

    async def retry_or_fail(self, nid: str, reason: str) -> None:
        s = self.steps[nid]
        retries = graph.int_or(self.p(nid).get("retries"), 1)
        if s.attempts <= retries:
            await self.submit(nid, s.input or self.run["input"], f"Retry {s.attempts} after: {reason}")
        else:
            await self.fail_step(nid, reason)

    # ------------------------------------------------------------ 2. human steps
    async def check_waiting(self, nid: str) -> None:
        s = self.steps[nid]
        p = self.p(nid)
        limit = graph.seconds(p.get("tl"), 86400)
        started = _ts(s.started_at)
        if started and _now() - started > timedelta(seconds=limit) and p.get("late") == "Reject the result":
            await self.fail_step(nid, f"Not reviewed within {p.get('tl') or '24 h'}; rejected.", "Use the failure path")

    # ------------------------------------------------------------ 3. starting steps
    async def submit(self, nid: str, prompt: str, note: str | None = None) -> None:
        name = self.nodes[nid][2]
        max_jobs = graph.int_or((self.cfg.get("limits") or {}).get("steps"), 12)
        if self.run["agent_jobs"] >= max_jobs:
            await self.fail_step(nid, f"The workflow reached its limit of {max_jobs} agent steps.", "Stop the workflow")
            return
        agent_id = self.run["agents"].get(name)
        url, headers = callback(self.settings, self.tid, agent_id)
        try:
            job = await self.kap.submit_agent_job(self.tid, agent_id, user_prompt=prompt, callback_url=url, callback_headers=headers)
        except KapError as exc:
            if exc.status == 429 or exc.status >= 500:
                await self.set_step(nid, status="pending", note=f"KAP is busy; trying again ({exc.status}).")
                self.deferred.add(nid)  # not again in this tick
                return
            await self.fail_step(nid, f"KAP refused the job: {exc}")
            return
        self.run["agent_jobs"] += 1
        self.run_fields["agent_jobs"] = self.run["agent_jobs"]
        seq = self.steps[nid].seq if self.steps[nid].seq is not None else self.next_seq()
        await self.set_step(nid, status="running", job_id=job["id"], input=prompt, attempts=self.steps[nid].attempts + 1, started_at=_now(), seq=seq, note=note)
        await self.st.mirror_job(self.tid, {"id": agent_id, "name": name}, job)

    async def evidence(self, without: set[str] | frozenset[str] = frozenset()) -> str:
        """Results of the finished agent and tool steps, and what the agents' tools returned (from the
        traces). `without`: steps whose own text is the answer being checked — their tool results still count."""
        parts = []
        for s in self.steps.values():
            if s.kind in ("agent", "aggregate", "tool") and s.status == "done" and s.output:
                if s.node_id not in without:
                    parts.append(f"[{s.label}] {s.output}")
                if s.job_id:
                    try:
                        ev = evidence_of(await self.st.trace(s.job_id))
                    except Exception:  # traces are a bonus here
                        ev = ""
                    if ev:
                        parts.append(ev)
        return "\n\n".join(parts)

    async def start(self, nid: str) -> None:
        s = self.steps[nid]
        n = self.nodes[nid]
        p = self.p(nid)
        ins = graph.inputs_of(self.cfg, self.steps, nid)
        # the request with the conversation so far (an application's run); the bare message for rule-based routing.
        # The question is the message as the router rewrote it to stand alone, when it did
        request = graph.with_context(self.question, self.run.get("context"))
        if n[1] in ("agent", "aggregate"):
            # a router hands on the request itself: it is already the prompt's first line
            ins = [x for x in ins if not (self.steps[x[0]].kind == "router" and x[2] in (self.run["input"], self.question, request))]
        if s.seq is None:
            await self.set_step(nid, seq=self.next_seq(), started_at=_now())
        kind = n[1]
        if kind == "output":
            answer = graph.combine(ins, self.entry_id)
            if answer:
                await self.finish_step(nid, answer)
            else:
                await self.fail_step(nid, "No step produced an answer.", "Stop the workflow")
        elif kind == "agent" and self.direct(nid):
            await self.answer_directly(nid, graph.agent_prompt(request, ins, self.entry_id))
        elif kind == "agent":
            await self.submit(nid, graph.agent_prompt(request, ins, self.entry_id))
        elif kind == "aggregate":
            if p.get("merge") == "First successful result":
                first = next(((label, text) for src, label, text in ins if src != self.entry_id), None)
                if first:
                    await self.finish_step(nid, first[1], f"Took the first result ({first[0]})")
                else:
                    await self.fail_step(nid, "No earlier step produced a result.")
            else:
                await self.submit(nid, graph.aggregate_prompt(request, ins, self.entry_id))
        elif kind == "router":
            await self.route(nid, request, ins)
        elif kind == "review" and p.get("rt") == "human":
            await self.set_step(nid, status="waiting", input=graph.combine(ins, self.entry_id), note="Waiting for a reviewer")
        elif kind == "review":
            await self.validate(nid, request, ins)
        elif kind == "fallback":
            await self.fallback(nid, request, ins)
        elif kind == "tool" and graph.platform_tool(n) == "indicator_series":
            await self.series_step(nid, ins)
        elif kind == "tool" and graph.platform_tool(n) == "indicator_details":
            await self.details_step(nid, ins)
        elif kind == "tool" and graph.platform_tool(n) == "economy_overview":
            await self.overview_step(nid)
        elif kind == "tool" and graph.platform_tool(n) == "indicator_choice":
            await self.choice_step(nid, ins)
        elif kind == "tool" and graph.platform_tool(n) == "rewrite_question":
            read_as = await self.rewrite()
            note = (read_as.strip() if read_as else
                    "Already a standalone question; passed on unchanged." if (self.run.get("context") or "").strip() else
                    "No conversation so far; passed on unchanged.")
            await self.finish_step(nid, self.question, note)
        elif kind == "tool":
            await self.fail_step(nid, "Tool steps cannot run on their own; KAP runs tools inside agents.", "Stop the workflow")
        else:
            await self.fail_step(nid, f"Unknown step type {kind}.", "Stop the workflow")

    @property
    def question(self) -> str:
        """The current message, or the standalone question the router rewrote it into."""
        return self.run.get("question") or self.run["input"]

    async def rewrite(self) -> str:
        """Router setting rewrite: with a conversation so far, the message becomes a standalone question for
        every later step ("what about 2024?" → "How was Qatar's economy in 2024?"). A failure keeps the message."""
        if not (self.run.get("context") or "").strip():
            return ""
        try:
            q = await decide.rewrite_question(await self.model(), self.run["context"], self.run["input"])
        except Exception as exc:
            log.warning("could not rewrite the question of run %s: %s", self.run["id"], exc)
            return ""
        if not q or q == self.run["input"]:
            return ""
        self.run["question"] = self.run_fields["question"] = q[:2000]
        return f" Read as: \"{self.run['question']}\"."

    async def route(self, nid: str, request: str, ins: list[tuple[str, str, str]]) -> None:
        p = self.p(nid)
        options = graph.route_options(self.cfg, nid)
        by = p.get("by") or "Rule-based conditions"
        read_as = await self.rewrite() if p.get("rewrite") in ("true", "yes", "1", True) else ""
        if read_as:
            request = graph.with_context(self.question, self.run.get("context"))
        passthrough = graph.combine(ins, self.entry_id) or request
        if by == "Rule-based conditions":
            target, why = graph.route_by_rule(self.cfg, nid, self.question)
        else:
            try:
                target, why = await decide.route_by_model(await self.model(), request, options, decide.examples_of(p.get("examples"), options))
                why = f"Decided by the model: {why}" if why else "Decided by the model"
            except Exception as exc:
                target = graph.default_route(self.cfg, nid)
                why = f"The model could not decide ({exc}); took the default path."
        if target is None:
            await self.fail_step(nid, "The router has no path to take.")
            return
        label = graph.label_of(self.nodes[target]) if target in self.nodes else target
        await self.finish_step(nid, passthrough, f"Routed to {label}. {why}{read_as}", chosen=[target])

    async def validate(self, nid: str, request: str, ins: list[tuple[str, str, str]]) -> None:
        p = self.p(nid)
        check = p.get("check") or "Numbers match the source data"
        answer = graph.combine(ins, self.entry_id)
        policy = "Stop and return an explanation" if p.get("onFail") == "Stop and return an explanation" else "Use the failure path"
        if not answer:
            await self.fail_step(nid, "Nothing to check: the earlier steps produced no answer.", policy)
            return
        # rewrite: a failed check sends the answer back once to the platform agent step that wrote it, with the
        # reason, before the failure path (the composer computed a change itself and the user got "could not confirm")
        rewrites = graph.int_or(p.get("rewrite"), 0)
        rewritten = 0
        while True:
            try:
                if check == decide.NUMBERS_CHECK:  # in code: exact, and no model call
                    ok, why = decide.check_numbers(answer, request, await self.evidence(without={src for src, _, _ in ins}))
                else:
                    ok, why = await decide.check_answer(await self.model(), check, request, answer, await self.evidence())
            except Exception as exc:
                await self.fail_step(nid, f"The check could not run: {exc}", policy)
                return
            writer = next((src for src, _, _ in ins if src in self.nodes and self.direct(src)), None) if len(ins) == 1 else None
            if ok or rewritten >= rewrites or writer is None:
                break
            rewritten += 1
            first = self.steps[writer].output or ""
            await self.answer_directly(writer, (self.steps[writer].input or "") +
                                       f"\n\nYour previous answer was rejected by the check ({check}): {why}.\nPrevious answer:\n{first}\n\n"
                                       "Write it again. Use only figures that appear in the payload, rounded as your instructions say; "
                                       "never compute a difference, percentage or average yourself. A change the payload gives in percentage "
                                       "points (yoy_pp, prev_pp, the change of an indicator in %) is written as points, never with a % sign.")
            if self.steps[writer].status != "done":
                await self.fail_step(nid, f"{check}: failed. {why}; the rewrite gave no answer.", policy)
                return
            ins = graph.inputs_of(self.cfg, self.steps, nid)
            answer = graph.combine(ins, self.entry_id)
        again = f" after {rewritten} rewrite of {self.steps[writer].label}" if rewritten and writer else ""
        if ok:
            await self.finish_step(nid, answer, f"{check}: passed{again}. {why}".strip())
        else:
            await self.fail_step(nid, f"{check}: failed{again}. {why}".strip(), policy)

    def direct(self, nid: str) -> bool:
        """An agent step set to run on the platform: one model call, no KAP job (for agents without tools)."""
        return self.nodes[nid][1] == "agent" and self.p(nid).get("run") == "platform"

    async def answer_directly(self, nid: str, prompt: str) -> None:
        """The agent's newest saved prompt (the platform's prompt history) as the system message and the
        step's prompt as the user message, straight to the model server: no wait in KAP's queue."""
        name = self.nodes[nid][2]
        saved = await self.st.latest_prompt(self.tid, name)
        if saved is None:
            await self.fail_step(nid, f"{name} has no saved prompt in the platform's prompt history; save it, or run the step in KAP.")
            return
        n, system = saved
        own_language = self.p(nid).get("lang") == "request"
        if own_language:
            # decided here, not by the model: earlier turns (e.g. a bilingual template) pulled it into Arabic
            lang = graph.language_of(self.run["input"])
            system = f"{system}\n\nThe user's current message is in {lang}. Write your whole reply in {lang}, whatever the language of earlier turns."
        tries = graph.int_or(self.p(nid).get("retries"), 1) + 1
        max_tokens = graph.int_or(self.p(nid).get("max_tokens"), 1000)
        messages = [{"role": "system", "content": system}, {"role": "user", "content": prompt}]
        # stream = 1: the reply is published piece by piece as the model writes it (the app shows it at once);
        # a retry or a rewrite after a failed check first tells the listener to drop what it has
        streamed = self.p(nid).get("stream") in ("1", "true", "yes", True) and hasattr(await self.model(), "stream")
        shown = bool(self.steps[nid].output)  # a rewrite: the first answer was already streamed
        why = "the model gave an empty answer"
        for attempt in range(1, tries + 1):
            try:
                if streamed:
                    if shown:
                        await self.publish({"ev": "replace", "step": nid, "label": name})
                    text = await self.stream_answer(nid, name, messages, max_tokens)
                    shown = shown or bool(text.strip())
                else:
                    text = await (await self.model()).complete(messages, max_tokens)
            except Exception as exc:  # the model server failed: try again, then the step fails
                why = f"the model server failed: {exc}"
                continue
            why_wrong = graph.wrong_language(self.run["input"], text) if own_language else None
            if why_wrong:
                why = f"the reply was not in the user's language ({why_wrong})"
                continue
            if text.strip():
                retried = f" after {attempt - 1} retry" if attempt > 1 else ""
                await self.finish_step(nid, text.strip(), f"Answered on the platform with prompt v{n} (no KAP job){retried}", input=prompt, attempts=attempt)
                return
        if streamed and shown:
            await self.publish({"ev": "replace", "step": nid, "label": name})
        await self.fail_step(nid, f"No answer: {why}.")

    async def stream_answer(self, nid: str, name: str, messages: list[dict[str, str]], max_tokens: int) -> str:
        """The model's reply, published in pieces (at word boundaries, a few words at a time) while it is written."""
        parts: list[str] = []
        pending = ""
        async for piece in (await self.model()).stream(messages, max_tokens):
            parts.append(piece)
            pending += piece
            if len(pending) >= STREAM_CHUNK:
                cut = max(pending.rfind(" "), pending.rfind("\n"))
                if cut > 0:
                    await self.publish({"ev": "delta", "step": nid, "label": name, "text": pending[:cut + 1]})
                    pending = pending[cut + 1:]
        text = "".join(parts)
        if self.p(nid).get("lang") == "request" and graph.wrong_language(self.run["input"], text):
            # the retry replaces it: say so before the listener reads on
            await self.publish({"ev": "replace", "step": nid, "label": name})
        elif pending:
            await self.publish({"ev": "delta", "step": nid, "label": name, "text": pending})
        return text

    async def series_step(self, nid: str, ins: list[tuple[str, str, str]]) -> None:
        """Indicator series: fill in every value of the series the data step's facts ask for, read from
        KAP's observations in one call each. Facts that ask for none are passed on unchanged."""
        text = graph.combine(ins, self.entry_id)
        if not text:
            await self.fail_step(nid, "Nothing to work on: the earlier steps produced no facts.")
            return
        facts = series.parse_facts(text)
        finer = await self.latest_at_finest(nid, facts) if facts else []
        wanted = series.requests(facts)
        if facts is None or not wanted:
            if finer:
                await self.finish_step(nid, json.dumps(facts, ensure_ascii=False), "; ".join(finer) + " (the latest at the finest frequency)")
            else:
                await self.finish_step(nid, text, "No series asked for; the facts are passed on unchanged.")
            return
        p = self.p(nid)
        name = p.get("collection") or "askai_indicators"
        try:
            cid = await self.kap.collection_id(self.tid, name)
            if cid is None:
                await self.fail_step(nid, f"KAP has no collection named {name}.")
                return
            fetched = {ext: await self.kap.indicator_observations(self.tid, cid, ext) for ext in wanted}
        except KapError as exc:
            await self.fail_step(nid, f"KAP did not return the series: {exc}")
            return
        out, note = series.fill(facts, fetched, graph.int_or(p.get("max"), series.MAX_POINTS))
        if finer:
            note = "; ".join(finer) + " (the latest at the finest frequency); " + note
        await self.finish_step(nid, json.dumps(out, ensure_ascii=False), note)

    async def latest_at_finest(self, nid: str, facts: dict[str, Any]) -> list[str]:
        """A "latest" value at the finest frequency with data, whatever frequency the data agent took (it answered
        "the latest Real GDP" with 2025, not Q4 2025). Not when the question names a period or asks for annual
        figures. Changes facts in place; returns notes. A KAP failure leaves the facts as they are."""
        if overview.period_of(self.question) or series.asks_for_annual(self.question):
            return []
        todo = [(ind, c) for ind in facts.get("indicators") or [] if (c := series.finer_candidates(ind))]
        if not todo:
            return []
        notes = []
        try:
            cid = await self.kap.collection_id(self.tid, self.p(nid).get("collection") or "askai_indicators")
            for ind, candidates in todo if cid else []:
                for freq, ext in candidates:
                    old = ind.get("frequency") or "?"
                    if series.use_latest(ind, freq, ext, await self.kap.indicator_observations(self.tid, cid, ext)):
                        notes.append(f"{ind.get('name') or ext}: {old} → {freq}")
                        break
        except KapError as exc:
            log.warning("finer series not read in run %s: %s", self.run["id"], exc)
        return notes

    async def overview_step(self, nid: str) -> None:
        """Economy overview: SCEAI's headline indicators (the step's "names"), each with its latest value and
        change, from the catalogue and KAP's observations. No KAP job, no model call."""
        p = self.p(nid)
        names = overview.names_of(p.get("names"))
        period = overview.period_of(self.question)  # "the economy in 2024": that year; none named: the latest
        source = p.get("source") or "scai_indicators"
        try:
            rows = await self.st.catalogue_by_names(self.tid, source, self.settings.secret_key, names)
        except Exception as exc:
            await self.fail_step(nid, f"The catalogue could not be read ({type(exc).__name__}: {exc}).")
            return
        if rows is None:
            await self.fail_step(nid, f"No PostgreSQL source named {source} in the platform: the overview needs SCEAI's catalogue.")
            return
        best = overview.best_rows(names, rows)
        try:
            cid = await self.kap.collection_id(self.tid, p.get("collection") or "askai_indicators")
            found = {}
            if cid:
                for name, row in best.items():
                    for freq, ext in overview.candidates(row, overview.frequencies_for(period)):
                        obs = await self.kap.indicator_observations(self.tid, cid, ext)
                        if obs and overview.select(obs, freq, period):  # data for the asked period
                            found[name] = (freq, ext, obs)
                            break
        except KapError as exc:
            await self.fail_step(nid, f"KAP did not return the series: {exc}")
            return
        facts, note = overview.build(names, best, found, period)
        if not facts["indicators"]:
            await self.fail_step(nid, note)
            return
        await self.finish_step(nid, json.dumps(facts, ensure_ascii=False), note)

    async def details_step(self, nid: str, ins: list[tuple[str, str, str]]) -> None:
        """Indicator details: SCEAI's catalogue unit (with its scale) and definitions for the facts'
        indicators. An addition, never a reason to fail: without the catalogue the facts pass on unchanged."""
        text = graph.combine(ins, self.entry_id)
        if not text:
            await self.fail_step(nid, "Nothing to work on: the earlier steps produced no facts.")
            return
        facts = series.parse_facts(text)
        ids = details.detail_ids(facts)
        if facts is None or not ids:
            await self.finish_step(nid, text, "No catalogue indicator in the facts; passed on unchanged.")
            return
        name = self.p(nid).get("source") or "scai_indicators"
        try:
            rows = await self.st.catalogue_rows(self.tid, name, self.settings.secret_key, ids)
        except Exception as exc:  # the catalogue is a bonus: log it and go on with KAP's own unit
            log.warning("catalogue lookup through source %s failed in run %s: %s", name, self.run["id"], exc)
            await self.finish_step(nid, text, f"The catalogue could not be read ({type(exc).__name__}: {exc}); passed on unchanged.")
            return
        if rows is None:
            await self.finish_step(nid, text, f"No PostgreSQL source named {name} in the platform; passed on unchanged.")
            return
        out, note = details.enrich(facts, rows)
        # SCEAI's own published changes for the values, only when the question asks about growth or a change (the
        # composer volunteered them otherwise); a bonus like the rest: none, and the facts go on
        try:
            changes = await self.st.published_changes(self.tid, name, self.settings.secret_key, ids) if details.asks_for_change(self.question) else []
            out, n = details.attach_changes(out, changes or [])
            if n:
                note += f"; SCEAI's published changes for {n} value{'s' if n != 1 else ''}"
        except Exception as exc:
            log.warning("published changes through source %s failed in run %s: %s", name, self.run["id"], exc)
        await self.finish_step(nid, json.dumps(out, ensure_ascii=False), note)

    async def choice_step(self, nid: str, ins: list[tuple[str, str, str]]) -> None:
        """Did you mean?: find_indicator's results from the data step's trace decide whether the question
        could mean another indicator as well (choice.alike); if so the facts get "candidates" and the
        composer asks. The trace is linked a moment after the job ends: the step waits for it (up to
        the step's "wait", default 8 s) by staying pending until the next tick."""
        text = graph.combine(ins, self.entry_id)
        facts = series.parse_facts(text)
        if not text or facts is None:
            await self.finish_step(nid, text or None, "No facts to check; passed on unchanged.")
            return
        job = next((self.steps[src].job_id for src, _, _ in ins if src in self.steps and self.steps[src].job_id), None)
        if not job:
            await self.finish_step(nid, text, "The facts came from no KAP job (no find_indicator results to compare); passed on unchanged.")
            return
        data = await self.st.job_data(job)
        s = self.steps[nid]
        started = _ts(s.started_at)
        waited = (_now() - started).total_seconds() if started else 0.0
        if not data["ready"] and waited < graph.seconds(self.p(nid).get("wait"), TRACE_WAIT_S):
            await self.set_step(nid, status="pending", note="Waiting for the data step's trace (find_indicator's matches)")
            self.deferred.add(nid)
            return
        if not data["ready"]:
            await self.finish_step(nid, text, f"The data step's trace was not ready after {waited:.0f} s; passed on unchanged.")
            return
        out, names = choice.apply(facts, data["tools"], self.question)
        if names:
            await self.finish_step(nid, json.dumps(out, ensure_ascii=False), "The question could mean " + " or ".join(names) + "; the composer asks which.")
        else:
            found = choice.found_indicators(data["tools"])
            await self.finish_step(nid, text, (f"One indicator fits the question among the {len(found)} found." if len(found) > 1 else
                                               "find_indicator found one indicator." if found else "No find_indicator results in the trace.") + " Passed on unchanged.")

    async def facts_answer(self) -> str | None:
        """A plain answer from the newest facts an earlier step produced (template.render), or None."""
        done = [s for s in self.steps.values() if s.kind in ("agent", "aggregate", "tool") and s.status == "done" and s.output]
        for s in sorted(done, key=lambda s: -(s.seq or 0)):
            facts = series.parse_facts(s.output)
            if facts is not None:
                return template.render(facts, graph.language_of(self.run["input"]))
        return None

    async def fallback(self, nid: str, request: str, ins: list[tuple[str, str, str]]) -> None:
        p = self.p(nid)
        action = p.get("action") or "Return a template answer"
        failed = [s for s in self.steps.values() if s.status == "failed"]
        # the router sent the request here, directly or through the step before (an "Oxford out of scope"
        # answer after the "Not about the economy" template)
        before = {src for src, _, _ in ins}
        routed = [s for s in self.steps.values() if s.kind == "router" and s.status == "done" and (nid in (s.chosen or []) or before & set(s.chosen or []))]
        reason = "; ".join(f"{s.label}: {s.note}" for s in failed) or (f"{routed[0].label} chose this path" if routed else "an earlier step failed")
        self.run_fields["fallback_used"] = True
        if action == "Return a template answer":
            # facts = 1: the figures the data step found, as plain sentences, instead of the fixed text
            # (the composer's wording failed, not the data); the fixed text when there are no facts
            from_facts = await self.facts_answer() if str(p.get("facts") or "").lower() in ("1", "true", "yes") else None
            if from_facts:
                await self.finish_step(nid, from_facts, f"Answer written from the facts (template) because {reason}")
                return
            # text_<step>: the text for requests a router sent to that step (Oxford down on a greeting introduces
            # Oxford instead of "could not be reached"); text otherwise
            chosen = {t for s in self.steps.values() if s.kind == "router" and s.status == "done" for t in (s.chosen or [])}
            routed_text = next(((p.get(f"text_{t}") or "").strip() for t in sorted(chosen) if (p.get(f"text_{t}") or "").strip()), "")
            await self.finish_step(nid, routed_text or (p.get("text") or "").strip() or TEMPLATE,
                                   f"Template answer{' for requests routed to ' + ', '.join(self.steps[t].label for t in sorted(chosen) if f'text_{t}' in p) if routed_text else ''} returned because {reason}")
        elif action == "Hand over to a human reviewer":
            await self.set_step(nid, status="waiting", input=graph.combine(ins, self.entry_id), note=f"Waiting for a person to answer, because {reason}")
        else:
            note = "Stopped" + (" (owner notification is not available yet)" if action == "Stop and notify the owner" else "")
            await self.finish_step(nid, None, note)
            raise Stop(f"Stopped by {self.steps[nid].label}: {reason}", f"The request could not be completed: {reason}")

    # ------------------------------------------------------------ the tick
    async def go(self) -> dict[str, Any]:
        run = self.run
        if run["status"] == "queued":
            self.run_fields.update(status="running", started_at=_now())
            run["started_at"] = self.run_fields["started_at"]
        e = self.steps.get(self.entry_id)
        if e and e.status == "pending":
            await self.set_step(self.entry_id, status="done", output=run["input"], seq=0, started_at=_now(), finished_at=_now())
        try:
            for nid, s in list(self.steps.items()):
                if s.status == "running" and s.job_id:
                    await self.follow(nid)
                elif s.status == "waiting":
                    await self.check_waiting(nid)
            self.check_duration()
            for _ in range(len(self.steps) * 2 + 2):
                ready, skipped = graph.advance(self.cfg, self.steps)
                ready = [nid for nid in ready if nid not in self.deferred]
                for nid in skipped:
                    await self.set_step(nid, status="skipped")
                together = [nid for nid in ready if self.direct(nid)]
                for nid in ready:
                    if nid not in together:
                        await self.start(nid)
                # agent steps run on the platform wait for the model: side by side (the follow-ups never
                # hold up the composer); a Stop raised by one is raised once all have finished
                for res in await asyncio.gather(*(self.start(nid) for nid in together), return_exceptions=True):
                    if isinstance(res, BaseException):
                        raise res
                if not ready and not skipped:
                    break
        except Stop as stop:
            return await self.end("failed", answer=stop.answer, error=stop.error)

        out = next((s for s in self.steps.values() if s.kind == "output"), None)
        if out and out.status == "done":
            return await self.end("succeeded", answer=out.output or "")
        if any(s.status == "running" for s in self.steps.values()):
            return await self.keep("running", self.poll_s)
        if any(s.status == "waiting" for s in self.steps.values()):
            return await self.keep("waiting", WAITING_POLL_S)
        if any(s.status == "pending" and s.note and s.note.startswith(("KAP is busy", "Waiting for")) for s in self.steps.values()):
            return await self.keep("running", self.poll_s)
        failed = [s for s in self.steps.values() if s.status == "failed"]
        error = "; ".join(f"{s.label}: {s.note}" for s in failed) or "The workflow could not reach its output (check the connections)."
        return await self.end("failed", answer=self.explanation(error), error=error)

    @property
    def poll_s(self) -> float:
        """A user waits on a run an application started: check its KAP jobs more often."""
        return self.settings.app_poll_s if self.run.get("trigger") == "app" else self.settings.eval_poll_s

    def check_duration(self) -> None:
        """limits.dur covers the automatic steps; it is not applied while a person reviews."""
        human = any(graph.is_human(self.cfg, n) or (n[1] == "fallback" and self.p(n[0]).get("action") == "Hand over to a human reviewer") for n in self.nodes.values())
        if human:
            return
        limit = graph.seconds((self.cfg.get("limits") or {}).get("dur"), 600)
        started = _ts(self.run.get("started_at"))
        if started and _now() - started > timedelta(seconds=limit):
            dur = (self.cfg.get("limits") or {}).get("dur") or "600 s"
            raise Stop(f"The workflow ran longer than its time limit ({dur}).", self.explanation(f"The workflow ran longer than its time limit ({dur})."))

    async def end(self, status: str, answer: str | None, error: str | None = None) -> dict[str, Any]:
        for nid, s in self.steps.items():
            if s.status == "pending":
                await self.set_step(nid, status="skipped")
            elif s.status in ("running", "waiting"):
                agent_id = self.run["agents"].get(self.nodes[nid][2]) if nid in self.nodes else None
                if s.status == "running" and s.job_id and agent_id:  # don't leave it in KAP's queue
                    try:
                        await self.kap.cancel_agent_job(self.tid, agent_id, s.job_id)
                    except (KapError, KeyError) as exc:
                        log.warning("could not cancel KAP job %s of run %s: %s", s.job_id, self.run["id"], exc)
                await self.set_step(nid, status="skipped", note=f"{s.note} · stopped: the workflow ended" if s.note else "Stopped: the workflow ended")
        if status == "succeeded" and answer:
            self.run_fields["grounding"] = await self.ground(answer)
        self.run_fields.update(status=status, answer=answer, error=error, finished_at=_now())
        await self.st.update_run(self.run["id"], {**self.run_fields, "polls": int(self.run.get("polls") or 0) + 1})
        await self.publish({"ev": "end", "status": status})
        return {"status": status}

    async def ground(self, answer: str) -> dict[str, Any] | None:
        """The answer's grounding record (grounding.assess), in code: the steps whose text is the answer are not
        their own evidence, their tool results still are. Never a reason to fail the run."""
        try:
            writers = {nid for nid, s in self.steps.items() if s.kind in ("agent", "aggregate", "fallback") and (s.output or "").strip() and s.output.strip() in answer}
            evidence = await self.evidence(without=writers)
            outcome = graph.outcome(self.cfg, self.steps)
            return grounding.assess(answer, graph.with_context(self.question, self.run.get("context")), evidence, outcome, self.run["input"])
        except Exception as exc:
            log.warning("could not assess the grounding of run %s: %s", self.run["id"], exc)
            return None

    async def keep(self, status: str, delay: float) -> dict[str, Any]:
        polls = int(self.run.get("polls") or 0) + 1
        self.run_fields.update(status=status, polls=polls)
        await self.st.update_run(self.run["id"], self.run_fields)
        return {"status": status, "next_in_s": delay, "polls": polls}


async def tick(pool: Any, kap: KapClient, settings: Settings, run_id: str, wake: bool = False) -> dict[str, Any]:
    """One tick. The regular ticks form a chain (each enqueues the next); a wake tick
    (a KAP job of the run finished) runs at once and never enqueues one, so the chain stays single."""
    st = SERVICES.store(pool)
    run = await st.get_run(None, run_id)
    if run is None or run["status"] not in ACTIVE:
        return {"skipped": "run is not active"}
    if not await st.try_lease(run_id, settings.lease_s):
        if not wake:  # keep the chain alive: a wake tick holds the run for a moment
            await enqueue_tick(pool, run, f"busy:{uuid.uuid4().hex[:12]}", 1)
        return {"skipped": "another tick is running"}
    t = Tick(st, kap, settings, run, await st.steps(run_id))
    try:
        out = await t.go()
    finally:
        await t.close()
        await st.release(run_id)
    if out.get("status") in ("running", "waiting") and not wake:
        await enqueue_tick(pool, run, str(out["polls"]), out["next_in_s"])
    return out


async def wake_for_job(pool: Any, job_id: str, status: str) -> str | None:
    """After a KAP callback: tick the run waiting on this job now instead of at its next poll."""
    run = await SERVICES.store(pool).active_run_for_job(job_id)
    if run is None:
        return None
    await queue.enqueue(pool, "wf_tick", {"run_id": run["id"], "wake": True}, tenant_id=run["tenant_id"], priority=1,
                        idempotency_key=f"wfwake:{run['id']}:{job_id}:{status}", max_attempts=1)
    return run["id"]


async def handle_wf_tick(pool: Any, kap: KapClient, settings: Settings, job: queue.Job) -> dict[str, Any]:
    run_id = job.payload["run_id"]
    wake = bool(job.payload.get("wake"))
    try:
        return await tick(pool, kap, settings, run_id, wake=wake)
    except Exception as exc:
        if wake:  # the regular tick chain is still there and retries; a failed wake never fails the run
            log.warning("wake tick of workflow run %s failed: %s", run_id, exc)
            return {"skipped": f"wake tick failed: {type(exc).__name__}"}
        final = job.attempts >= job.max_attempts or (isinstance(exc, KapError) and exc.status < 500 and exc.status != 429)
        if final:
            log.exception("workflow run %s failed", run_id)
            st = SERVICES.store(pool)
            await st.update_run(run_id, {"status": "failed", "error": f"{type(exc).__name__}: {exc}"[:2000], "finished_at": _now()})
            await st.release(run_id)
        raise
