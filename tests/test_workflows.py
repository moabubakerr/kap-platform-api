"""Workflows: graph rules, API contract and runs (fake store, KAP and model server)."""
import asyncio
import json
import uuid
from datetime import timedelta

import pytest
from fastapi.testclient import TestClient

from kap_platform.api.app import create_api
from kap_platform.config import Settings
from kap_platform.workflows import graph, runner
from kap_platform.workflows.graph import Step

from pg_fakes import SBX, FakeQueuePool
from wf_fakes import AGENTS, FakeModel, FakeWfKap, MemoryWfStore

AUTH = {"Authorization": "Bearer k1"}
BASE = f"/api/t/{SBX}"
Q = "What was inflation in March 2026?"


def cfg(nodes, edges, np=None, limits=None, onErr=""):
    return {"nodes": nodes, "edges": edges, "np": np or {}, "limits": limits or {"dur": "600 s", "steps": "12"}, "onErr": onErr, "pos": {}, "io": {}, "map": [], "mode": "", "fail": ""}


def doc(c, dis=None):
    return {"n": "Test workflow", "purpose": "p", "entry": "Chat", "evSets": [], "dis": dis, "vers": [{"v": "v2", "st": "Draft", "cfg": c}, {"v": "v1", "st": "Published", "cfg": c}]}


SEQ = cfg(
    [["in", "entry", "Request", "Chat"], ["a", "agent", "ind_agent", ""], ["b", "agent", "writer", ""], ["out", "output", "Answer", ""]],
    [["in", "a", "seq", "", ""], ["a", "b", "seq", "", ""], ["b", "out", "seq", "", ""]],
)
ROUTED = cfg(
    [["in", "entry", "Request", ""], ["r", "router", "Router", ""], ["ind", "agent", "ind_agent", ""], ["doc", "agent", "doc_agent", ""], ["out", "output", "Answer", ""]],
    [["in", "r", "seq", "", ""], ["r", "ind", "cond", "inflation, prices, indicators", ""], ["r", "doc", "cond", "strategy | documents | policy", ""], ["ind", "out", "seq", "", ""], ["doc", "out", "seq", "", ""]],
)
PARALLEL = cfg(
    [["in", "entry", "Request", ""], ["a", "agent", "ind_agent", ""], ["b", "agent", "doc_agent", ""], ["g", "aggregate", "writer", ""], ["out", "output", "Answer", ""]],
    [["in", "a", "par", "", ""], ["in", "b", "par", "", ""], ["a", "g", "seq", "", ""], ["b", "g", "seq", "", ""], ["g", "out", "seq", "", ""]],
)
# data step → indicator series → writer → numeric check, with a fallback (Ask AI's data path)
SERIES = cfg(
    [["in", "entry", "Request", ""], ["a", "agent", "ind_agent", ""], ["s", "tool", "Indicator series", "indicator_series"], ["b", "agent", "writer", ""],
     ["v", "review", "Numeric verifier", ""], ["fb", "fallback", "Not confirmed", ""], ["out", "output", "Answer", ""]],
    [["in", "a", "seq", "", ""], ["a", "s", "seq", "", ""], ["s", "b", "seq", "", ""], ["b", "v", "seq", "", ""], ["v", "out", "seq", "", ""],
     ["a", "fb", "fallback", "", ""], ["s", "fb", "fallback", "", ""], ["v", "fb", "fallback", "", ""], ["fb", "out", "seq", "", ""]],
    np={"s": {"collection": "askai_indicators", "max": "40"}, "v": {"check": "Numbers match the source data"}, "fb": {"text": "Could not confirm."}},
)


@pytest.fixture
def env(monkeypatch):
    db: dict = {}
    model = FakeModel()
    monkeypatch.setattr(runner, "SERVICES", runner.Services(store_factory=lambda pool: MemoryWfStore(db), model_factory=lambda s: model))
    pool, kap = FakeQueuePool(), FakeWfKap()
    settings = Settings(api_keys=["k1"], tenants_file="none.yaml", public_base_url="http://platform-api:8080", hook_token="hook")

    async def pool_factory():
        return pool

    with TestClient(create_api(settings, pool_factory=pool_factory, kap_factory=lambda: kap)) as c:
        yield {"c": c, "db": db, "pool": pool, "kap": kap, "model": model, "settings": settings}


def tick(env, rid):
    return asyncio.run(runner.tick(env["pool"], env["kap"], env["settings"], rid))


def start(env, c_, input=Q, **kw):
    c = env["c"]
    assert c.put(f"{BASE}/workflows/test_wf", json={"doc": doc(c_)}, headers=AUTH).status_code in (200, 201)
    r = c.post(f"{BASE}/workflow-runs", json={"workflow_id": "test_wf", "input": input, **kw}, headers=AUTH)
    assert r.status_code == 201, r.text
    return r.json()


def get(env, rid):
    return env["c"].get(f"{BASE}/workflow-runs/{rid}", headers=AUTH).json()


def st(run):
    return {s["node_id"]: s["status"] for s in run["steps"]}


# ---------------------------------------------------------------- graph rules
def test_graph_rules():
    steps = {n[0]: Step(n[0], n[1], graph.label_of(n)) for n in ROUTED["nodes"]}
    steps["in"].status, steps["in"].output = "done", Q
    assert graph.advance(ROUTED, steps) == (["r"], [])
    steps["r"].status, steps["r"].chosen, steps["r"].output = "done", ["ind"], Q
    assert graph.advance(ROUTED, steps) == (["ind"], ["doc"])
    assert graph.route_by_rule(ROUTED, "r", "What is the national strategy for tourism?")[0] == "doc"
    assert graph.route_by_rule(ROUTED, "r", Q)[0] == "ind"
    target, why = graph.route_by_rule(ROUTED, "r", "Hello there")
    assert target == "doc" and "default" in why  # no match: the last path
    assert graph.route_by_rule({**ROUTED, "np": {"r": {"def": "ind_agent"}}}, "r", "Hello there")[0] == "ind"
    assert [graph.seconds(x, 1) for x in ("60 s", "2 min", "24 h", "3 days", "bad", None)] == [60, 120, 86400, 259200, 1, 1]
    assert graph.agent_prompt(Q, [("in", "Request", Q)], "in") == Q
    assert graph.agent_prompt(Q, [("a", "ind_agent", "4.17%")], "in") == f"{Q}\n\nUse these results from earlier steps:\n\n### ind_agent\n4.17%"
    bad = cfg([["in", "entry", "", ""], ["t", "tool", "kap:search", ""], ["a", "agent", "ghost", ""], ["r", "router", "", ""], ["out", "output", "", ""]], [["in", "a", "seq", "", ""], ["r", "a", "cond", "", ""]])
    probs = graph.problems(bad, AGENTS)
    assert any("tool steps cannot run" in p for p in probs) and any("ghost: no such agent" in p for p in probs)
    assert any("two conditional paths" in p for p in probs) and any("Set the condition" in p for p in probs) and any("no path from the entry" in p for p in probs)
    assert graph.problems(SEQ, AGENTS) == []
    assert graph.problems(SERIES, AGENTS) == []  # a tool the platform runs itself is fine


# ---------------------------------------------------------------- platform steps
def test_platform_tools_are_documented_with_their_uses(env):
    """GET /platform-tools: every step the platform runs itself, what it does, its settings, and the workflows
    whose published version uses it (the console's Tools page)."""
    from kap_platform.workflows import tooldocs
    assert set(tooldocs.DOCS) == set(graph.PLATFORM_TOOLS)
    c = env["c"]
    assert c.put(f"{BASE}/workflows/test_wf", json={"doc": doc(SERIES)}, headers=AUTH).status_code == 201
    items = c.get(f"{BASE}/platform-tools", headers=AUTH).json()["items"]
    assert [i["id"] for i in items] == [k for k in graph.PLATFORM_TOOLS if k not in tooldocs.HIDDEN] and "indicator_choice" not in [i["id"] for i in items]
    s = next(i for i in items if i["id"] == "indicator_series")
    assert s["label"] == "Indicator series" and s["kind"] == "rule" and s["what"] and s["how"] and s["reads"] and s["produces"]
    assert [x["k"] for x in s["settings"]] == ["collection", "max"]
    assert s["used_by"] == [{"workflow": "test_wf", "name": "Test workflow", "version": "v1", "step": "s", "label": "Indicator series"}]
    assert next(i for i in items if i["id"] == "rewrite_question")["used_by"] == []


# ---------------------------------------------------------------- documents
def test_workflow_documents(env):
    c = env["c"]
    r = c.put(f"{BASE}/workflows/test_wf", json={"doc": doc(SEQ)}, headers=AUTH)
    assert r.status_code == 201 and r.json()["doc"]["n"] == "Test workflow"
    assert c.put(f"{BASE}/workflows/test_wf", json={"doc": {**doc(SEQ), "n": "Renamed"}}, headers=AUTH).status_code == 200
    page = c.get(f"{BASE}/workflows", headers=AUTH).json()
    assert page["total"] == 1 and page["items"][0]["doc"]["n"] == "Renamed"
    assert c.put(f"{BASE}/workflows/Bad-Id", json={"doc": doc(SEQ)}, headers=AUTH).status_code == 422
    assert c.put(f"{BASE}/workflows/test_wf", json={"doc": {"n": "x", "vers": []}}, headers=AUTH).status_code == 422
    assert c.delete(f"{BASE}/workflows/test_wf", headers=AUTH).status_code == 204
    assert c.get(f"{BASE}/workflows/test_wf", headers=AUTH).status_code == 404


def test_start_refusals(env):
    c = env["c"]
    assert c.post(f"{BASE}/workflow-runs", json={"workflow_id": "nope_wf", "input": Q}, headers=AUTH).status_code == 404
    c.put(f"{BASE}/workflows/dis_wf", json={"doc": doc(SEQ, dis={"reason": "unsafe answers"})}, headers=AUTH)
    r = c.post(f"{BASE}/workflow-runs", json={"workflow_id": "dis_wf", "input": Q}, headers=AUTH)
    assert r.status_code == 409 and "unsafe answers" in r.json()["message"]
    c.put(f"{BASE}/workflows/test_wf", json={"doc": doc(SEQ)}, headers=AUTH)
    bad = cfg([["in", "entry", "", ""], ["a", "agent", "ghost", ""], ["out", "output", "", ""]], [["in", "a", "seq", "", ""], ["a", "out", "seq", "", ""]])
    r = c.post(f"{BASE}/workflow-runs", json={"workflow_id": "test_wf", "input": Q, "cfg": bad}, headers=AUTH)
    assert r.status_code == 422 and r.json()["type"] == "workflow_invalid" and r.json()["data"]["problems"] == ["ghost: no such agent in KAP."]
    assert c.post(f"{BASE}/workflow-runs", json={"workflow_id": "test_wf", "input": Q, "cfg": SEQ, "trigger": "api"}, headers=AUTH).status_code == 422
    assert c.post(f"{BASE}/workflow-runs", json={"workflow_id": "test_wf", "input": Q, "version": "v9"}, headers=AUTH).status_code == 404


# ---------------------------------------------------------------- runs
def test_sequential_run(env):
    kap = env["kap"]
    run = start(env, SEQ)
    assert run["version"] == "v1" and run["status"] == "queued" and run["workflow_name"] == "Test workflow"  # the published version
    assert env["pool"].enqueued[-1]["kind"] == "wf_tick"
    tick(env, run["id"])
    r = get(env, run["id"])
    assert r["status"] == "running" and st(r) == {"in": "done", "a": "running", "b": "pending", "out": "pending"}
    j = kap.open_jobs("ind_agent")[0]
    assert j["user_prompt"] == Q and j["callback_url"].endswith(f"/agents/{AGENTS['ind_agent']}/jobs")
    kap.finish("ind_agent", '{"answer": "Inflation was 4.17% in March 2026."}')
    tick(env, run["id"])
    assert kap.open_jobs("writer")[0]["user_prompt"] == f"{Q}\n\nUse these results from earlier steps:\n\n### ind_agent\nInflation was 4.17% in March 2026."
    kap.finish("writer", "Inflation in March 2026 was 4.17%.")
    out = tick(env, run["id"])
    r = get(env, run["id"])
    assert out == {"status": "succeeded"} and r["status"] == "succeeded" and r["answer"] == "Inflation in March 2026 was 4.17%."
    assert [s["node_id"] for s in r["steps"]] == ["in", "a", "b", "out"] and [s["seq"] for s in r["steps"]] == [0, 1, 2, 3]
    assert r["agent_jobs"] == 2 and len(env["db"]["mirrored"]) >= 2
    assert tick(env, run["id"]) == {"skipped": "run is not active"}
    page = env["c"].get(f"{BASE}/workflow-runs", params={"workflow_id": "test_wf"}, headers=AUTH).json()
    assert page["total"] == 1 and page["items"][0]["path"] == [["in", "done", 0], ["a", "done", 1], ["b", "done", 2], ["out", "done", 3]] and "steps" not in page["items"][0]


def test_rule_router_skips_the_other_branch(env):
    kap = env["kap"]
    run = start(env, ROUTED)
    tick(env, run["id"])
    r = get(env, run["id"])
    assert st(r) == {"in": "done", "r": "done", "ind": "running", "doc": "skipped", "out": "pending"}
    assert next(s for s in r["steps"] if s["node_id"] == "r")["note"].startswith("Routed to ind_agent.")
    kap.finish("ind_agent", "4.17%")
    tick(env, run["id"])
    r = get(env, run["id"])
    assert r["status"] == "succeeded" and r["answer"] == "4.17%" and not kap.open_jobs("doc_agent")


def test_model_router(env):
    env["model"].route = 2
    c = {**ROUTED, "np": {"r": {"by": "writer"}}}
    run = start(env, c, input="anything")
    tick(env, run["id"])
    r = get(env, run["id"])
    assert st(r)["doc"] == "running" and st(r)["ind"] == "skipped"
    assert "Decided by the model" in next(s for s in r["steps"] if s["node_id"] == "r")["note"]
    assert "PATHS" in env["model"].calls[0][1]["content"] and "2. strategy | documents | policy" in env["model"].calls[0][1]["content"]


def test_parallel_then_aggregate(env):
    kap = env["kap"]
    run = start(env, PARALLEL)
    tick(env, run["id"])
    assert len(kap.open_jobs()) == 2  # both branches at once
    kap.finish("ind_agent", "Qatar 4.17%")
    tick(env, run["id"])
    assert st(get(env, run["id"]))["g"] == "pending"  # waits for all incoming steps
    kap.finish("doc_agent", "Strategy target 3%")
    tick(env, run["id"])
    prompt = kap.open_jobs("writer")[0]["user_prompt"]
    assert prompt.startswith(f"Request: {Q}\n\nCombine the results below") and "### ind_agent\nQatar 4.17%" in prompt and "### doc_agent\nStrategy target 3%" in prompt
    kap.finish("writer", "Combined.")
    tick(env, run["id"])
    assert get(env, run["id"])["answer"] == "Combined."

    # "First successful result" needs no aggregator agent and does not wait
    c2 = {**PARALLEL, "np": {"g": {"merge": "First successful result", "wait": "First completed step"}}}
    run = start(env, c2)
    tick(env, run["id"])
    kap.finish("doc_agent", "Doc first")
    tick(env, run["id"])
    r = get(env, run["id"])
    assert r["status"] == "succeeded" and r["answer"] == "Doc first"


def test_failure_path_to_template_fallback(env):
    kap = env["kap"]
    c = cfg(
        [["in", "entry", "", ""], ["a", "agent", "ind_agent", ""], ["fb", "fallback", "Template answer", ""], ["out", "output", "", ""]],
        [["in", "a", "seq", "", ""], ["a", "out", "seq", "", ""], ["a", "fb", "fallback", "", ""], ["fb", "out", "seq", "", ""]],
        np={"a": {"retries": "0"}, "fb": {"action": "Return a template answer", "text": "No official data is available."}},
    )
    run = start(env, c)
    tick(env, run["id"])
    kap.finish("ind_agent", None, status="failed", error="tool timeout")
    tick(env, run["id"])
    r = get(env, run["id"])
    assert r["status"] == "succeeded" and r["answer"] == "No official data is available." and r["fallback_used"] is True
    assert st(r) == {"in": "done", "a": "failed", "fb": "done", "out": "done"}
    assert next(s for s in r["steps"] if s["node_id"] == "a")["note"] == "The KAP job failed: tool timeout"


def test_template_fallback_text_by_route(env):
    """text_<step>: a template fallback says something else for requests the router sent to that step
    (Oxford down on a greeting introduces the Oxford agent instead of "could not be reached")."""
    kap = env["kap"]
    c = cfg(
        [["in", "entry", "", ""], ["r", "router", "Router", ""], ["about", "agent", "doc_agent", ""], ["ind", "agent", "ind_agent", ""],
         ["ox", "agent", "writer", ""], ["fb", "fallback", "Oxford unavailable", ""], ["out", "output", "", ""]],
        [["in", "r", "seq", "", ""], ["r", "about", "cond", "hello | hi", ""], ["r", "ind", "cond", "inflation", ""], ["r", "ox", "seq", "", ""],
         ["about", "out", "seq", "", ""], ["ind", "out", "seq", "", ""], ["ox", "out", "seq", "", ""], ["ox", "fb", "fallback", "", ""], ["fb", "out", "seq", "", ""]],
        np={"ox": {"retries": "0"}, "fb": {"action": "Return a template answer", "text": "Oxford is down.", "text_about": "I am the Oxford agent."}},
    )
    run = start(env, c, input="hello")
    tick(env, run["id"])
    kap.finish("doc_agent", "Hi!")
    kap.finish("writer", None, status="failed", error="tool timeout")
    tick(env, run["id"])
    r = get(env, run["id"])
    fb = next(s for s in r["steps"] if s["node_id"] == "fb")
    assert r["status"] == "succeeded" and fb["output"] == "I am the Oxford agent." and fb["note"].startswith("Template answer for requests routed to doc_agent returned because")
    # an economic question: the plain text
    run = start(env, c, input="inflation?")
    tick(env, run["id"])
    kap.finish("ind_agent", "4.1%")
    kap.finish("writer", None, status="failed", error="tool timeout")
    tick(env, run["id"])
    assert next(s for s in get(env, run["id"])["steps"] if s["node_id"] == "fb")["output"] == "Oxford is down."


def test_retry_then_success(env):
    kap = env["kap"]
    run = start(env, SEQ)  # default retries: 1
    tick(env, run["id"])
    kap.finish("ind_agent", None, status="failed", error="model overloaded")
    tick(env, run["id"])
    s = next(x for x in get(env, run["id"])["steps"] if x["node_id"] == "a")
    assert s["status"] == "running" and s["attempts"] == 2 and s["note"].startswith("Retry 1 after: The KAP job failed")
    kap.finish("ind_agent", "4.17%")
    tick(env, run["id"])
    assert st(get(env, run["id"]))["b"] == "running"


def test_failure_without_path_stops_with_explanation(env):
    kap = env["kap"]
    run = start(env, {**SEQ, "np": {"a": {"retries": "0"}}, "onErr": "Stop and return an explanation"})
    tick(env, run["id"])
    kap.finish("ind_agent", None, status="failed", error="boom")
    tick(env, run["id"])
    r = get(env, run["id"])
    assert r["status"] == "failed" and r["error"] == "ind_agent: The KAP job failed: boom"
    assert r["answer"] == "The request could not be completed. ind_agent: The KAP job failed: boom"
    assert st(r) == {"in": "done", "a": "failed", "b": "skipped", "out": "skipped"}


def test_continue_without_result(env):
    kap = env["kap"]
    c = {**PARALLEL, "np": {"a": {"retries": "0", "onErr": "Continue without this result"}}}
    run = start(env, c)
    tick(env, run["id"])
    kap.finish("ind_agent", None, status="failed", error="x")
    kap.finish("doc_agent", "Doc only")
    tick(env, run["id"])
    prompt = kap.open_jobs("writer")[0]["user_prompt"]
    assert "### doc_agent" in prompt and "ind_agent" not in prompt


CHECKED = cfg(
    [["in", "entry", "", ""], ["a", "agent", "ind_agent", ""], ["b", "agent", "writer", ""], ["v", "review", "Numeric verifier", ""], ["fb", "fallback", "", ""], ["out", "output", "", ""]],
    [["in", "a", "seq", "", ""], ["a", "b", "seq", "", ""], ["b", "v", "seq", "", ""], ["v", "out", "seq", "", ""], ["v", "fb", "fallback", "", ""], ["fb", "out", "seq", "", ""]],
    np={"v": {"check": "Numbers match the source data"}},
)
FACTS = '{"indicators": [{"name": "Inflation", "unit": "%", "values": [{"period": "2026-03-01", "value": "4.1694"}]}]}'


def checked_run(env, c, answer):
    run = start(env, c)
    tick(env, run["id"])
    env["kap"].finish("ind_agent", FACTS)
    tick(env, run["id"])
    env["kap"].finish("writer", answer)
    tick(env, run["id"])
    return get(env, run["id"])


def test_validator_failure_goes_to_fallback(env):
    # "Numbers match the source data" runs in code: 4.71 is neither in the facts nor in the question
    r = checked_run(env, CHECKED, "Inflation was 4.71% in March 2026.")
    v = next(s for s in r["steps"] if s["node_id"] == "v")
    assert v["status"] == "failed" and v["note"] == "Numbers match the source data: failed. not in the source data: 4.71"
    assert r["status"] == "succeeded" and r["fallback_used"] and r["answer"] == runner.TEMPLATE
    o = r["outcome"]
    assert o["verified"] is False and o["fallback"] is True and o["by"] == ["Fallback"] and [p["text"] for p in o["parts"]] == [runner.TEMPLATE]
    assert o["checks"] == [{"step": "v", "label": "Numeric verifier", "passed": False, "note": v["note"]}]
    assert env["model"].calls == []  # no model call for this check
    assert r["grounding"]["assessment"] == "flagged" and r["grounding"]["problems"] == [f"Numeric verifier failed: {v['note']}", "The fallback wrote the answer: Fallback"]

    # passing check: 4.17 is the facts' 4.1694 rounded, 2026 is in the question; the answer flows through
    r = checked_run(env, CHECKED, "Inflation was 4.17% in March 2026.")
    assert r["status"] == "succeeded" and r["answer"] == "Inflation was 4.17% in March 2026." and st(r)["fb"] == "skipped"
    o = r["outcome"]
    assert o["verified"] is True and o["fallback"] is False and o["by"] == ["writer"]
    assert o["checks"][0]["note"] == "Numbers match the source data: passed. all 2 figures match the source data"
    assert r["grounding"]["assessment"] == "partly" and r["grounding"]["problems"] == ["No source for: Inflation"]  # the facts carry no provenance
    assert o["parts"] == [{"step": "v", "label": "Numeric verifier", "kind": "review", "by": ["writer"], "text": "Inflation was 4.17% in March 2026."}]

    # the answer is not its own evidence: a writer alone cannot pass the check with figures nobody returned
    alone = cfg(
        [["in", "entry", "", ""], ["a", "agent", "ind_agent", ""], ["v", "review", "", ""], ["out", "output", "", ""]],
        [["in", "a", "seq", "", ""], ["a", "v", "seq", "", ""], ["v", "out", "seq", "", ""]],
        np={"v": {"check": "Numbers match the source data"}},
    )
    run = start(env, alone)
    tick(env, run["id"])
    env["kap"].finish("ind_agent", "Inflation was 4.71%.")
    tick(env, run["id"])
    assert get(env, run["id"])["status"] == "failed"


def test_other_checks_ask_the_model(env):
    env["model"].check, env["model"].reason = False, "the answer is in English"
    c = {**CHECKED, "np": {"v": {"check": "Answer language matches the question"}}}
    r = checked_run(env, c, "Inflation was 4.71% in March 2026.")
    assert r["answer"] == runner.TEMPLATE
    rule = env["model"].calls[0][1]["content"]
    assert "same language as the request" in rule and "[writer] Inflation was 4.71% in March 2026." in rule


# ---------------------------------------------------------------- application runs (e.g. Ask AI)
CTX = "User: What was inflation in February 2026?\nAssistant: Inflation in February 2026 was 3.9%."
META = {"source": "askai", "session_id": "s-1", "message_id": "m-1"}


def test_app_run_context_meta_and_outcome(env):
    kap = env["kap"]
    c = {**ROUTED, "np": {"r": {"by": "writer"}}}
    run = start(env, c, input="And in March?", trigger="app", context=CTX, meta=META, created_by="askai")
    assert run["trigger"] == "app" and run["meta"] == META and run["context"] == CTX
    tick(env, run["id"])
    routing = env["model"].calls[0][1]["content"]
    assert "Conversation so far (for context only):\n" + CTX in routing and "Current message (answer this one):\nAnd in March?" in routing
    prompt = kap.open_jobs("ind_agent")[0]["user_prompt"]
    assert prompt == graph.with_context("And in March?", CTX)  # once, without the router's copy of the request
    kap.finish("ind_agent", "Inflation in March 2026 was 4.17%.")
    tick(env, run["id"])
    r = get(env, run["id"])
    assert r["status"] == "succeeded" and r["answer"] == "Inflation in March 2026 was 4.17%."
    o = r["outcome"]
    assert o["parts"] == [{"step": "ind", "label": "ind_agent", "kind": "agent", "by": ["ind_agent"], "text": r["answer"]}]
    assert o["route"] == [{"step": "r", "label": "Router", "to": ["ind_agent"]}] and o["checks"] == [] and o["verified"] is None and o["fallback"] is False

    q = lambda **p: env["c"].get(f"{BASE}/workflow-runs", params=p, headers=AUTH).json()  # noqa: E731
    start(env, SEQ)  # a test run: not an application's
    assert q(trigger="app")["total"] == 1 and q(session_id="s-1")["items"][0]["meta"] == META and q(session_id="s-2")["total"] == 0
    assert q()["total"] == 2 and "context" not in q()["items"][0] and "outcome" not in q()["items"][0]

    # rule-based routing reads the current message only, not the conversation
    run = start(env, ROUTED, input=Q, trigger="app", context="User: tell me about the national strategy documents and policy", meta=META)
    tick(env, run["id"])
    assert st(get(env, run["id"]))["ind"] == "running"

    bad = env["c"].post(f"{BASE}/workflow-runs", json={"workflow_id": "test_wf", "input": Q, "trigger": "app", "meta": {"session_id": "x" * 600}}, headers=AUTH)
    assert bad.status_code == 422


def test_outcome_of_parallel_parts():
    c = cfg(
        [["in", "entry", "", ""], ["a", "agent", "ind_agent", ""], ["b", "agent", "doc_agent", ""], ["out", "output", "", ""]],
        [["in", "a", "par", "", ""], ["in", "b", "par", "", ""], ["a", "out", "seq", "", ""], ["b", "out", "seq", "", ""]],
    )
    steps = {n[0]: Step(n[0], n[1], graph.label_of(n), status="done") for n in c["nodes"]}
    steps["a"].output, steps["b"].output, steps["out"].output = "SCEAI: 4.17%", "Oxford: 4.2%", "joined"
    o = graph.outcome(c, steps)
    assert [(p["label"], p["text"]) for p in o["parts"]] == [("ind_agent", "SCEAI: 4.17%"), ("doc_agent", "Oxford: 4.2%")]
    assert o["by"] == ["ind_agent", "doc_agent"] and o["verified"] is None
    assert o["complete"] is True
    # still going: the branch that finished is reported, the other is not yet
    steps["out"].status, steps["out"].output, steps["b"].status, steps["b"].output = "pending", None, "running", None
    o = graph.outcome(c, steps)
    assert o["complete"] is False and [p["label"] for p in o["parts"]] == ["ind_agent"]
    steps["out"].status = "skipped"  # a run that ended without an answer has no parts
    assert graph.outcome(c, steps)["parts"] == []
    assert graph.with_context("Q", None) == "Q" and graph.with_context("Q", "  ") == "Q"


def test_human_review(env):
    c = cfg(
        [["in", "entry", "", ""], ["a", "agent", "ind_agent", ""], ["h", "review", "Human review", ""], ["out", "output", "", ""]],
        [["in", "a", "seq", "", ""], ["a", "h", "seq", "", ""], ["h", "out", "seq", "", ""]],
        np={"h": {"rt": "human"}}, limits={"dur": "1 s", "steps": "5"},
    )
    run = start(env, c)
    tick(env, run["id"])
    env["kap"].finish("ind_agent", "Draft answer 4.17%")
    out = tick(env, run["id"])
    assert out["status"] == "waiting" and out["next_in_s"] == runner.WAITING_POLL_S
    r = get(env, run["id"])
    h = next(s for s in r["steps"] if s["node_id"] == "h")
    assert r["status"] == "waiting" and h["status"] == "waiting" and h["input"] == "Draft answer 4.17%"
    # the 1 s duration limit does not apply while a person reviews
    env["db"]["runs"][run["id"]]["started_at"] -= timedelta(minutes=5)
    assert tick(env, run["id"])["status"] == "waiting"

    rv = env["c"].post(f"{BASE}/workflow-runs/{run['id']}/steps/h/review", json={"approve": True, "answer": "Final: 4.17% (March 2026)", "comment": "checked"}, headers=AUTH)
    assert rv.status_code == 200 and next(s for s in rv.json()["steps"] if s["node_id"] == "h")["note"] == "Approved with an edited answer: checked"
    assert env["pool"].enqueued[-1]["idempotency_key"].startswith(f"wftick:{run['id']}:review:h:")
    tick(env, run["id"])
    r = get(env, run["id"])
    assert r["status"] == "succeeded" and r["answer"] == "Final: 4.17% (March 2026)"
    assert env["c"].post(f"{BASE}/workflow-runs/{run['id']}/steps/h/review", json={"approve": True}, headers=AUTH).status_code == 409


def test_duration_limit_and_cancel(env):
    run = start(env, {**SEQ, "limits": {"dur": "30 s", "steps": "12"}})
    tick(env, run["id"])
    first = env["kap"].open_jobs()[0]["id"]
    env["db"]["runs"][run["id"]]["started_at"] -= timedelta(seconds=31)
    tick(env, run["id"])
    r = get(env, run["id"])
    assert r["status"] == "failed" and r["error"] == "The workflow ran longer than its time limit (30 s)."
    assert st(r)["a"] == "skipped" and env["kap"].jobs[first]["status"] == "cancelled"

    run = start(env, SEQ)
    tick(env, run["id"])
    job = env["kap"].open_jobs()[0]["id"]
    r = env["c"].post(f"{BASE}/workflow-runs/{run['id']}/cancel", headers=AUTH).json()
    assert r["status"] == "cancelled" and st(r)["a"] == "skipped"
    assert env["kap"].jobs[job]["status"] == "cancelled"  # its KAP job is stopped too, not left in KAP's queue
    # a KAP job leads back to its workflow run (Monitoring links a job to its run)
    found = env["c"].get(f"{BASE}/workflow-runs", params={"job_id": job}, headers=AUTH).json()
    assert [x["id"] for x in found["items"]] == [run["id"]]
    assert env["c"].get(f"{BASE}/workflow-runs", params={"job_id": "not-a-job"}, headers=AUTH).json()["items"] == []
    assert tick(env, run["id"]) == {"skipped": "run is not active"}


def test_kap_busy_and_step_limit(env):
    kap = env["kap"]
    kap.busy = 1
    run = start(env, SEQ)
    out = tick(env, run["id"])
    r = get(env, run["id"])
    assert out["status"] == "running" and st(r)["a"] == "pending" and "KAP is busy" in next(s for s in r["steps"] if s["node_id"] == "a")["note"]
    tick(env, run["id"])
    assert st(get(env, run["id"]))["a"] == "running"
    kap.finish("ind_agent", "first run's answer")  # leave no open job behind for the next run

    run = start(env, {**SEQ, "limits": {"dur": "600 s", "steps": "1"}})
    tick(env, run["id"])
    kap.finish("ind_agent", "4.17%")
    tick(env, run["id"])
    r = get(env, run["id"])
    assert r["status"] == "failed" and "limit of 1 agent steps" in r["error"]


def test_lease_and_tick_failure(env, monkeypatch):
    run = start(env, SEQ)
    env["db"]["leases"][run["id"]] = True
    assert tick(env, run["id"]) == {"skipped": "another tick is running"}
    env["db"]["leases"].clear()

    async def boom(*_a, **_k):
        raise RuntimeError("database went away")

    monkeypatch.setattr(runner, "tick", boom)
    from kap_platform import queue

    job = queue.Job(id=None, tenant_id=None, kind="wf_tick", payload={"run_id": run["id"]}, attempts=3, max_attempts=3)
    with pytest.raises(RuntimeError):
        asyncio.run(runner.handle_wf_tick(env["pool"], env["kap"], env["settings"], job))
    r = get(env, run["id"])
    assert r["status"] == "failed" and r["error"] == "RuntimeError: database went away"
    # a failed wake tick leaves the run alone (the regular chain retries)
    run2 = start(env, SEQ)
    wake = queue.Job(id=None, tenant_id=None, kind="wf_tick", payload={"run_id": run2["id"], "wake": True}, attempts=1, max_attempts=1)
    assert asyncio.run(runner.handle_wf_tick(env["pool"], env["kap"], env["settings"], wake))["skipped"].startswith("wake tick failed")
    assert get(env, run2["id"])["status"] == "queued"


def test_run_data_from_traces(env):
    kap, db = env["kap"], env["db"]
    run = start(env, SEQ, trigger="app")
    tick(env, run["id"])
    j1 = kap.finish("ind_agent", '{"answer": "Inflation was 4.17% in March 2026."}')
    tick(env, run["id"])
    j2 = kap.finish("writer", "Inflation was 4.17% in March 2026.")
    tick(env, run["id"])
    assert get(env, run["id"])["status"] == "succeeded"
    assert "data" not in get(env, run["id"])["outcome"]  # only on request
    value = {"tool": "get_indicator_value", "input": {"indicator_id": "cms.ab.m.overall", "period_start": "2026-03-01"}, "output": {"value": "4.17", "unit": "%"}}
    db["job_data"] = {j1["id"]: {"ready": True, "tools": [value]}, j2["id"]: {"ready": False, "tools": []}}
    url = f"{BASE}/workflow-runs/{run['id']}?include=data"
    d = env["c"].get(url, headers=AUTH).json()["outcome"]["data"]
    assert d["ready"] is False and [s["label"] for s in d["steps"]] == ["ind_agent", "writer"]
    assert d["steps"][0]["tools"] == [value] and d["steps"][0]["job_id"] == j1["id"]
    db["job_data"][j2["id"]]["ready"] = True
    db["job_data"][j1["id"]]["tools"].append({"tool": "get_time_series", "input": {}, "output": "x" * 70_000})
    d = env["c"].get(url, headers=AUTH).json()["outcome"]["data"]
    assert d["ready"] is True and d["steps"][0]["tools"][1] == {"tool": "get_time_series", "input": {}, "output": None, "truncated": True}


def test_busy_lease_keeps_the_chain_alive(env):
    run = start(env, SEQ)
    env["db"]["leases"][run["id"]] = True
    n = len(env["pool"].enqueued)
    tick(env, run["id"])
    assert len(env["pool"].enqueued) == n + 1 and env["pool"].enqueued[-1]["idempotency_key"].startswith(f"wftick:{run['id']}:busy:")
    asyncio.run(runner.tick(env["pool"], env["kap"], env["settings"], run["id"], wake=True))
    assert len(env["pool"].enqueued) == n + 1  # a wake tick never enqueues


def test_app_runs_poll_faster(env):
    s = env["settings"]
    test_run = start(env, SEQ)
    assert tick(env, test_run["id"])["next_in_s"] == s.eval_poll_s
    app_run = start(env, SEQ, trigger="app", meta={"source": "askai"})
    assert tick(env, app_run["id"])["next_in_s"] == s.app_poll_s < s.eval_poll_s


def test_kap_callback_wakes_the_run(env):
    kap, pool = env["kap"], env["pool"]
    run = start(env, SEQ)
    tick(env, run["id"])
    job = kap.finish("ind_agent", '{"answer": "Inflation was 4.17% in March 2026."}')
    assert asyncio.run(runner.wake_for_job(pool, "no-such-job", "succeeded")) is None
    assert asyncio.run(runner.wake_for_job(pool, job["id"], "succeeded")) == run["id"]
    w = pool.enqueued[-1]
    assert w["kind"] == "wf_tick" and w["payload"] == {"run_id": run["id"], "wake": True} and w["idempotency_key"] == f"wfwake:{run['id']}:{job['id']}:succeeded"
    n = len(pool.enqueued)
    out = asyncio.run(runner.tick(pool, kap, env["settings"], run["id"], wake=True))
    assert out["status"] == "running" and st(get(env, run["id"]))["a"] == "done" and st(get(env, run["id"]))["b"] == "running"
    assert len(pool.enqueued) == n  # the chain's own next tick is still scheduled; the wake adds none
    # the job of a finished step no longer wakes anything
    assert asyncio.run(runner.wake_for_job(pool, job["id"], "succeeded")) is None


# ---------------------------------------------------------------- indicator series (trends without a call per period)
GDP = "cms.fc6dccb5e10148bd6a3008dea2389ab1.a.overall"
GDP_OBS = [{"external_id": GDP, "period_type": "year", "period_start": f"{y}-01-01", "value": v, "status": "valid", "source": "NPC"}
           for y, v in ((2025, "736.638"), (2024, "715.866"), (2023, "696.697"), (2022, "686.131074"), (2021, "658.569862"))]
TREND_FACTS = ('{"question": "How has Real GDP changed over the last 3 years?", "language": "en", "indicators": [{"name": "Real GDP", "unit": "QAR", '
               '"values": [], "result": {"kind": "trend", "value": null}, "series": {"external_id": "' + GDP + '", "from": null, "to": null, "last_years": 3}}], '
               '"not_found": null}')


def test_indicator_series_fills_a_trend(env):
    kap = env["kap"]
    kap.observations[GDP] = GDP_OBS
    run = start(env, SERIES, input="How has Real GDP changed over the last 3 years?", trigger="app")
    tick(env, run["id"])
    kap.finish("ind_agent", TREND_FACTS)
    tick(env, run["id"])
    r = get(env, run["id"])
    s = next(x for x in r["steps"] if x["node_id"] == "s")
    assert s["status"] == "done" and s["note"] == "Real GDP: 3 values, 2023-01-01 to 2025-01-01 (from KAP's indicator observations)"
    assert kap.observation_calls == [(kap.collections["askai_indicators"], GDP)]
    prompt = kap.open_jobs("writer")[0]["user_prompt"]
    assert "### Indicator series" in prompt and '"value": "736.638"' in prompt and '"2023-01-01"' in prompt and "686.131074" not in prompt
    kap.finish("writer", "Real GDP rose from 696.70 QAR billion in 2023 to 736.64 QAR billion in 2025.")
    tick(env, run["id"])
    r = get(env, run["id"])
    assert r["status"] == "succeeded" and r["answer"].startswith("Real GDP rose") and r["outcome"]["verified"] is True
    # the grounding record, measured in code when the run ended: every figure in the series, the indicator sourced (NPC)
    g = r["grounding"]
    assert g["assessment"] == "supported" and g["problems"] == [] and (g["figures"], g["found"]) == (4, 4) and (g["indicators"], g["sourced"]) == (1, 1)
    listed = env["c"].get(f"{BASE}/workflow-runs?trigger=app", headers=AUTH).json()["items"][0]
    assert listed["grounding"]["assessment"] == "supported"


def test_indicator_series_passes_other_facts_on(env):
    kap = env["kap"]
    run = start(env, SERIES)
    tick(env, run["id"])
    kap.finish("ind_agent", FACTS)
    tick(env, run["id"])
    s = next(x for x in get(env, run["id"])["steps"] if x["node_id"] == "s")
    assert s["status"] == "done" and s["output"] == FACTS and s["note"].startswith("No series asked for")
    assert kap.observation_calls == []


def test_indicator_series_without_its_collection_takes_the_fallback(env):
    kap = env["kap"]
    kap.collections = {}
    run = start(env, SERIES)
    tick(env, run["id"])
    kap.finish("ind_agent", TREND_FACTS)
    tick(env, run["id"])
    r = get(env, run["id"])
    s = next(x for x in r["steps"] if x["node_id"] == "s")
    assert s["status"] == "failed" and s["note"] == "KAP has no collection named askai_indicators."
    assert r["status"] == "succeeded" and r["answer"] == "Could not confirm." and r["fallback_used"]


def test_fallback_chosen_by_the_router_says_so(env):
    c = cfg(
        [["in", "entry", "", ""], ["r", "router", "Router", ""], ["ind", "agent", "ind_agent", ""], ["oos", "fallback", "Out of scope", ""], ["out", "output", "", ""]],
        [["in", "r", "seq", "", ""], ["r", "ind", "cond", "inflation, prices", ""], ["r", "oos", "cond", "weather | football", ""], ["ind", "out", "seq", "", ""], ["oos", "out", "seq", "", ""]],
        np={"oos": {"text": "Outside what I can answer."}},
    )
    run = start(env, c, input="Who won the football match?")
    tick(env, run["id"])
    r = get(env, run["id"])
    note = next(s["note"] for s in r["steps"] if s["node_id"] == "oos")
    assert r["answer"] == "Outside what I can answer." and note == "Template answer returned because Router chose this path"


def test_step_time_limit_cancels_the_kap_job(env):
    """A step given up on (time limit) stops its KAP job too, or the job still runs later and holds the
    tenant's slot in KAP's queue; a retry then submits a new job, and only that one stays open."""
    kap, db = env["kap"], env["db"]
    c = {**SEQ, "np": {"a": {"timeout": "30 s", "retries": "1"}}}
    run = start(env, c)
    tick(env, run["id"])
    first = kap.open_jobs("ind_agent")[0]["id"]
    db["steps"][run["id"]]["a"].started_at = runner._now() - timedelta(seconds=31)
    tick(env, run["id"])
    assert kap.jobs[first]["status"] == "cancelled"
    open_ = kap.open_jobs("ind_agent")
    assert len(open_) == 1 and open_[0]["id"] != first  # the retry
    db["steps"][run["id"]]["a"].started_at = runner._now() - timedelta(seconds=31)
    tick(env, run["id"])
    assert kap.jobs[open_[0]["id"]]["status"] == "cancelled" and get(env, run["id"])["status"] == "failed"


# ---------------------------------------------------------------- agent steps run on the platform (no KAP job)
DIRECT = cfg(
    [["in", "entry", "", ""], ["a", "agent", "ind_agent", ""], ["b", "agent", "writer", ""], ["c", "agent", "doc_agent", ""], ["out", "output", "", ""]],
    [["in", "a", "seq", "", ""], ["a", "b", "seq", "", ""], ["a", "c", "par", "", ""], ["b", "out", "seq", "", ""], ["c", "out", "seq", "", ""]],
    np={"b": {"run": "platform"}, "c": {"run": "platform", "onErr": "Continue without this result"}},
)


def test_agent_steps_run_on_the_platform(env):
    kap, db, model = env["kap"], env["db"], env["model"]
    db["prompts"] = {"writer": ["old prompt", "You write the answer."], "doc_agent": ["You suggest follow-ups."]}
    run = start(env, DIRECT)
    tick(env, run["id"])
    kap.finish("ind_agent", "Inflation was 4.17% in March 2026.")
    tick(env, run["id"])
    r = get(env, run["id"])
    assert r["status"] == "succeeded" and st(r) == {"in": "done", "a": "done", "b": "done", "c": "done", "out": "done"}
    assert kap.open_jobs() == [] and len(kap.jobs) == 1 and r["agent_jobs"] == 1  # only the data step went to KAP
    b = next(s for s in r["steps"] if s["node_id"] == "b")
    assert b["note"] == "Answered on the platform with prompt v2 (no KAP job)" and b["output"] == "Written by the model." and b["job_id"] is None
    systems = sorted(c[0]["content"] for c in model.calls)
    assert systems == ["You suggest follow-ups.", "You write the answer."]  # both in the same tick, each with its newest prompt
    assert all("Inflation was 4.17%" in c[1]["content"] for c in model.calls)


def test_platform_step_without_a_prompt_or_with_a_failing_model(env):
    kap, db, model = env["kap"], env["db"], env["model"]
    db["prompts"] = {"doc_agent": ["You suggest follow-ups."]}  # none for writer
    run = start(env, DIRECT)
    tick(env, run["id"])
    kap.finish("ind_agent", "Inflation was 4.17%.")
    tick(env, run["id"])
    r = get(env, run["id"])
    b = next(s for s in r["steps"] if s["node_id"] == "b")
    assert r["status"] == "failed" and "writer has no saved prompt" in b["note"]

    db["prompts"]["writer"] = ["You write the answer."]
    model.agent_reply = RuntimeError("model server answered 503")
    run = start(env, DIRECT)
    tick(env, run["id"])
    kap.finish("ind_agent", "Inflation was 4.17%.")
    tick(env, run["id"])
    r = get(env, run["id"])
    b = next(s for s in r["steps"] if s["node_id"] == "b")
    c = next(s for s in r["steps"] if s["node_id"] == "c")
    assert b["status"] == "failed" and b["note"] == "No answer: the model server failed: model server answered 503."
    assert c["status"] == "done" and c["note"].startswith("Failed; continued without this result")
    assert len([x for x in model.calls if x[0]["content"] == "You write the answer."]) == 2  # one retry (the default)


def test_steps_ready_together_go_to_kap_in_node_order(env):
    c = cfg(
        [["in", "entry", "", ""], ["r", "router", "Router", ""], ["a", "agent", "ind_agent", ""], ["d", "agent", "doc_agent", ""],
         ["x", "agent", "writer", ""], ["out", "output", "", ""]],
        [["in", "r", "seq", "", ""], ["r", "a", "cond", "inflation", ""], ["r", "d", "cond", "strategy", ""], ["r", "x", "seq", "", ""],
         ["a", "out", "seq", "", ""], ["d", "out", "seq", "", ""], ["x", "out", "seq", "", ""]],
    )
    run = start(env, c)
    tick(env, run["id"])
    assert [env["kap"].jobs[j]["agent"] for j in env["kap"].order] == ["ind_agent", "writer"]


def test_platform_step_replies_in_the_language_of_the_current_message(env):
    """8 Dec 2026: an English question answered in Arabic, because an earlier turn (a bilingual template) was Arabic."""
    assert graph.language_of("What is the latest value of Real GDP?") == "English"
    assert graph.language_of("ما هو آخر تحليل للتضخم؟ GDP") == "Arabic"
    kap, db, model = env["kap"], env["db"], env["model"]
    db["prompts"] = {"writer": ["You write the answer."], "doc_agent": ["You suggest follow-ups."]}
    c = {**DIRECT, "np": {"b": {"run": "platform", "lang": "request"}, "c": {"run": "platform"}}}
    run = start(env, c, input="What is the latest value of Real GDP?", context="Assistant: لم يتمكن ASK AI من تأكيد ذلك")
    tick(env, run["id"])
    kap.finish("ind_agent", '{"indicators": []}')
    tick(env, run["id"])
    systems = {c[0]["content"].split("\n")[0]: c[0]["content"] for c in model.calls}
    assert systems["You write the answer."].endswith("The user's current message is in English. Write your whole reply in English, whatever the language of earlier turns.")
    assert systems["You suggest follow-ups."] == "You suggest follow-ups."  # no lang setting: the prompt as saved


def test_platform_step_retries_a_reply_in_chinese(env):
    """8 Dec 2026: follow-ups came back as 卡塔尔的实际GDP趋势如何？ for an Arabic question."""
    assert graph.foreign_script("卡塔尔的实际GDP趋势如何？") and not graph.foreign_script("ما هو الناتج المحلي؟ Real GDP 2025")
    kap, db, model = env["kap"], env["db"], env["model"]
    db["prompts"] = {"writer": ["You write the answer."], "doc_agent": ["You suggest follow-ups."]}
    c = {**DIRECT, "np": {"b": {"run": "platform", "lang": "request"}, "c": {"run": "platform", "lang": "request", "onErr": "Continue without this result"}}}
    model.agent_reply = ["卡塔尔的实际GDP趋势如何？", "How has Real GDP trended?", "卡塔尔", "卡塔尔"]
    run = start(env, c)
    tick(env, run["id"])
    kap.finish("ind_agent", '{"indicators": []}')
    tick(env, run["id"])
    r = get(env, run["id"])
    outs = {s["node_id"]: s for s in r["steps"]}
    good = [s for s in (outs["b"], outs["c"]) if s["status"] == "done" and s["output"] == "How has Real GDP trended?"]
    bad = [s for s in (outs["b"], outs["c"]) if s not in good]
    assert len(good) == 1 and "after 1 retry" in good[0]["note"]
    # the other got Chinese twice: it fails (here: the optional step continues without it, or the writer stops the run)
    assert "not in the user's language" in bad[0]["note"]


# ---------------------------------------------------------------- indicator details (SCEAI's catalogue)
DETAILS = cfg(
    [["in", "entry", "", ""], ["a", "agent", "ind_agent", ""], ["d", "tool", "Indicator details", "indicator_details"], ["b", "agent", "writer", ""], ["out", "output", "", ""]],
    [["in", "a", "seq", "", ""], ["a", "d", "seq", "", ""], ["d", "b", "seq", "", ""], ["b", "out", "seq", "", ""]],
    np={"d": {"source": "scai_indicators"}},
)
GDP_FACTS = '{"indicators": [{"name": "Real GDP", "unit": "QAR", "external_id": "' + GDP + '", "values": [{"period": "2025-10-01", "value": "185.17"}]}]}'
GDP_ROW = {"indicator_detail_id": "fc6dccb5-e101-48bd-6a30-08dea2389ab1", "published_detail_id": None, "unit_en": "QAR", "unit_ar": "ريال قطري",
           "format": "bn0.0", "definition_en": "Gross domestic product at constant prices.", "definition_ar": None}


def details_run(env, question=Q):
    run = start(env, DETAILS, input=question)
    tick(env, run["id"])
    env["kap"].finish("ind_agent", GDP_FACTS)
    tick(env, run["id"])
    r = get(env, run["id"])
    return next(s for s in r["steps"] if s["node_id"] == "d"), env["kap"].open_jobs("writer")[0]["user_prompt"]


def test_indicator_details_adds_the_catalogue_unit(env):
    env["db"]["catalogue"] = {"scai_indicators": [GDP_ROW]}
    d, prompt = details_run(env)
    assert d["status"] == "done" and d["note"] == "Real GDP: unit Bn QAR, 1 decimal, definition (from SCEAI's catalogue)"
    assert '"unit": "Bn QAR"' in prompt and "Gross domestic product at constant prices." in prompt


def test_indicator_details_never_fails_the_run(env):
    d, prompt = details_run(env)  # no source of that name
    assert d["status"] == "done" and d["output"] == GDP_FACTS and d["note"] == "No PostgreSQL source named scai_indicators in the platform; passed on unchanged."
    env["db"]["catalogue"] = {"scai_indicators": OSError("connection refused")}
    d, _ = details_run(env)
    assert d["status"] == "done" and d["output"] == GDP_FACTS and "could not be read (OSError: connection refused)" in d["note"]


# ---------------------------------------------------------------- a failed check goes back to the writer once
REWRITE = {**CHECKED, "np": {"b": {"run": "platform"}, "v": {"check": "Numbers match the source data", "rewrite": "1"}}}


def test_failed_check_rewrites_the_answer_once(env):
    env["db"]["prompts"] = {"writer": ["You write the answer."]}
    env["model"].agent_reply = ["Inflation rose by 0.52 points to 4.17% in March 2026.", "Inflation was 4.17% in March 2026."]
    run = start(env, REWRITE)
    tick(env, run["id"])
    env["kap"].finish("ind_agent", FACTS)
    tick(env, run["id"])
    r = get(env, run["id"])
    v = next(s for s in r["steps"] if s["node_id"] == "v")
    assert r["answer"] == "Inflation was 4.17% in March 2026." and v["note"].startswith("Numbers match the source data: passed after 1 rewrite of writer")
    second = env["model"].calls[-1][1]["content"]
    assert "rejected by the check" in second and "not in the source data: 0.52" in second

    # rewritten and still wrong: the failure path, as before
    env["model"].agent_reply = ["It rose by 0.52 points.", "It rose by 0.52 points again."]
    run = start(env, REWRITE)
    tick(env, run["id"])
    env["kap"].finish("ind_agent", FACTS)
    tick(env, run["id"])
    r = get(env, run["id"])
    v = next(s for s in r["steps"] if s["node_id"] == "v")
    assert r["answer"] == runner.TEMPLATE and v["note"].startswith("Numbers match the source data: failed after 1 rewrite of writer")


# ---------------------------------------------------------------- feedback from the application's users
def test_feedback_is_linked_to_the_run(env):
    c = env["c"]
    run = start(env, SEQ, trigger="app", context=CTX, meta=META)
    url = f"{BASE}/workflow-runs/feedback"
    r = c.post(url, json={"message_id": "m-1", "rating": 2, "comment": " Wrong period. ", "source": "askai"}, headers=AUTH)
    assert r.status_code == 201, r.text
    assert r.json()["run_id"] == run["id"] and r.json()["comment"] == "Wrong period."
    assert c.post(url, json={"run_id": run["id"], "rating": 5}, headers=AUTH).status_code == 201
    d = get(env, run["id"])
    assert [(f["rating"], f["comment"], f["source"]) for f in d["feedback"]] == [(5, None, ""), (2, "Wrong period.", "askai")]  # newest first
    listed = c.get(f"{BASE}/workflow-runs?trigger=app", headers=AUTH).json()["items"]
    assert listed[0]["id"] == run["id"] and listed[0]["rating"] == 5
    assert c.post(url, json={"message_id": "no-such", "rating": 4}, headers=AUTH).status_code == 404
    assert c.post(url, json={"rating": 4}, headers=AUTH).status_code == 422
    assert c.post(url, json={"message_id": "m-1", "rating": 6}, headers=AUTH).status_code == 422
    # the console's Feedback page: every rating of the tenant with its run
    page = c.get(f"{BASE}/workflow-runs/feedback?limit=1", headers=AUTH).json()
    assert page["total"] == 2 and page["has_next"] and [f["rating"] for f in page["items"]] == [5]
    f = c.get(f"{BASE}/workflow-runs/feedback?offset=1", headers=AUTH).json()["items"][0]
    assert f["rating"] == 2 and f["run_id"] == run["id"] and f["workflow_id"] == run["workflow_id"] and f["input"] == run["input"]
    assert f["run_status"] in ("queued", "running") and f["meta"]["message_id"] == "m-1" and isinstance(f["created_at"], str)


def test_kap_step_reply_in_another_script_is_retried(env):
    """8 Dec 2026: Oxford (a KAP agent) greeted "سلام" in Thai. A KAP step with lang = request retries such a reply."""
    assert graph.foreign_script("สวัสดีค่ะ") and graph.foreign_script("Привет") and not graph.foreign_script("Real GDP · الناتج 2025")
    kap = env["kap"]
    c = {**SEQ, "np": {"a": {"lang": "request", "retries": "1"}}}
    run = start(env, c, input="سلام")
    tick(env, run["id"])
    kap.finish("ind_agent", "สวัสดีค่ะ")
    tick(env, run["id"])
    a = next(s for s in get(env, run["id"])["steps"] if s["node_id"] == "a")
    assert a["status"] == "running" and a["attempts"] == 2 and "not in the user's language" in a["note"]
    kap.finish("ind_agent", "وعليكم السلام")
    tick(env, run["id"])
    a = next(s for s in get(env, run["id"])["steps"] if s["node_id"] == "a")
    assert a["status"] == "done" and a["output"] == "وعليكم السلام"


def test_economy_overview_step_needs_no_kap_job(env):
    kap = env["kap"]
    env["db"]["catalogue"] = {"scai_indicators": [{**GDP_ROW, "name_en": "Real GDP", "published_detail_id": GDP_ROW["indicator_detail_id"], "is_published": True}]}
    kap.observations[GDP.replace(".a.", ".q.")] = [{"period_start": "2025-07-01", "value": "180.0"}, {"period_start": "2025-10-01", "value": "185.17"}]
    c = cfg([["in", "entry", "", ""], ["o", "tool", "Economy overview", "economy_overview"], ["b", "agent", "writer", ""], ["out", "output", "", ""]],
            [["in", "o", "seq", "", ""], ["o", "b", "seq", "", ""], ["b", "out", "seq", "", ""]],
            np={"o": {"names": "Real GDP | Inflation", "source": "scai_indicators"}})
    run = start(env, c, input="How is Qatar's economy doing?")
    tick(env, run["id"])
    o = next(s for s in get(env, run["id"])["steps"] if s["node_id"] == "o")
    assert o["status"] == "done" and o["note"].startswith("1 of 2 headline indicators, latest; none for Inflation")
    assert kap.observation_calls == [(kap.collections["askai_indicators"], GDP.replace(".a.", ".m.")), (kap.collections["askai_indicators"], GDP.replace(".a.", ".q."))]
    assert '"change": "5.2"' in kap.open_jobs("writer")[0]["user_prompt"] and len(kap.jobs) == 1  # only the writer: a KAP job in this test graph


# ---------------------------------------------------------------- the router: follow-ups rewritten, examples
def test_router_rewrites_a_follow_up_and_shows_examples(env):
    kap, model = env["kap"], env["model"]
    model.route, model.rewrite_to = 1, "How was Qatar's economy in 2024?"
    c = {**ROUTED, "np": {"r": {"by": "Model", "rewrite": "true", "examples": "What is inflation? => ind\nWhy? => doc\nBad line\nX => nowhere"}}}
    assert runner.decide.examples_of(c["np"]["r"]["examples"], graph.route_options(c, "r")) == [("What is inflation?", 1), ("Why?", 2)]
    run = start(env, c, input="what about 2024", context="User: How is Qatar's economy doing?\nAssistant: Real GDP …", trigger="app")
    tick(env, run["id"])
    r = get(env, run["id"])
    note = next(s["note"] for s in r["steps"] if s["node_id"] == "r")
    assert r["question"] == "How was Qatar's economy in 2024?" and note.endswith('Read as: "How was Qatar\'s economy in 2024?".')
    route_call = next(m for m in model.calls if "You route a request" in m[0]["content"])[1]["content"]
    assert "Current message (answer this one):\nHow was Qatar's economy in 2024?" in route_call
    assert "EXAMPLES (question → path):\n- What is inflation? → 1\n- Why? → 2" in route_call
    assert "How was Qatar's economy in 2024?" in kap.open_jobs("ind_agent")[0]["user_prompt"]  # every later step reads it

    # no conversation so far: nothing to rewrite, no model call for it
    model.calls.clear()
    run = start(env, c, input="What was inflation in March 2026?")
    tick(env, run["id"])
    assert get(env, run["id"])["question"] is None and not any("You rewrite" in m[0]["content"] for m in model.calls)


def test_indicator_details_attaches_sceai_published_changes(env):
    from decimal import Decimal
    env["db"]["catalogue"] = {"scai_indicators": [GDP_ROW]}
    env["db"]["published"] = [{"detail_id": "fc6dccb5-e101-48bd-6a30-08dea2389ab1", "period": "2025-10-01", "granularity": "quarterly",
                               "quarterly_yoy_percent": Decimal("2.9"), "quarterly_qoq_percent": Decimal("-0.44")}]
    d, prompt = details_run(env, "How has Real GDP changed from the previous quarter?")  # a change question: the changes are attached
    assert d["note"].endswith("; SCEAI's published changes for 1 value") and '"yoy_pct": "2.9"' in prompt and '"prev_pct": "-0.44"' in prompt


def test_question_rewrite_is_a_step_of_its_own(env):
    kap, model = env["kap"], env["model"]
    model.route, model.rewrite_to = 1, "In short, what was the share of non-hydrocarbon exports in 2019?"
    c = cfg([["in", "entry", "Request", ""], ["q", "tool", "Question rewrite", "rewrite_question"], ["r", "router", "Router", ""],
             ["ind", "agent", "ind_agent", ""], ["doc", "agent", "doc_agent", ""], ["out", "output", "Answer", ""]],
            [["in", "q", "seq", "", ""], ["q", "r", "seq", "", ""], ["r", "ind", "cond", "inflation, prices, indicators", ""],
             ["r", "doc", "cond", "strategy | documents", ""], ["ind", "out", "seq", "", ""], ["doc", "out", "seq", "", ""]],
            np={"r": {"by": "Model"}})
    run = start(env, c, input="in short", context="User: What was the share of non-hydrocarbon exports in 2019?\nAssistant: 32.0%.", trigger="app")
    tick(env, run["id"])
    r = get(env, run["id"])
    q = next(s for s in r["steps"] if s["node_id"] == "q")
    assert q["status"] == "done" and q["output"] == model.rewrite_to and q["note"] == f'Read as: "{model.rewrite_to}".'
    assert r["question"] == model.rewrite_to and model.rewrite_to in kap.open_jobs("ind_agent")[0]["user_prompt"]
    assert "### Router" not in kap.open_jobs("ind_agent")[0]["user_prompt"]  # the question is the prompt's first line, not an earlier result
    # no conversation: passed on as it is
    run = start(env, c, input="What is inflation?")
    tick(env, run["id"])
    q = next(s for s in get(env, run["id"])["steps"] if s["node_id"] == "q")
    assert q["output"] == "What is inflation?" and q["note"] == "No conversation so far; passed on unchanged."


def test_latest_is_taken_at_the_finest_frequency(env):
    """Evaluation, 8 Dec 2026: "What is the latest value of Real GDP?" was answered with 2025 (annual, 736.6)
    instead of Q4 2025 (185.2): the series step replaces a "latest" annual value with the finer series' newest."""
    kap = env["kap"]
    kap.observations[GDP.replace(".a.", ".q.")] = [{"period_start": "2025-07-01", "period_type": "quarter", "value": "186.0"},
                                                    {"period_start": "2025-10-01", "period_type": "quarter", "value": "185.17"}]
    latest = ('{"indicators": [{"name": "Real GDP", "unit": "QAR", "external_id": "' + GDP + '", "frequency": "A", '
              '"values": [{"period": "2025-01-01", "value": "736.638"}], "result": {"kind": "latest", "value": "736.638"}}]}')

    def series_step(question):
        run = start(env, SERIES, input=question)
        tick(env, run["id"])
        kap.finish("ind_agent", latest)
        tick(env, run["id"])
        return next(s for s in get(env, run["id"])["steps"] if s["node_id"] == "s")

    s = series_step("What is the latest value of Real GDP?")
    assert s["note"] == "Real GDP: A → Q (the latest at the finest frequency)"
    ind = json.loads(s["output"])["indicators"][0]
    assert ind["frequency"] == "Q" and ind["external_id"].endswith(".q.overall") and ind["values"][0]["value"] == "185.17"
    assert ind["result"] == {"kind": "latest", "value": None}
    # asked for the year, or for a period: the agent's value stays
    for q in ("What is the latest annual Real GDP?", "What was Real GDP in 2025?"):
        assert series_step(q)["note"].startswith("No series asked for")


def test_router_edge_except_skips_a_step_for_some_paths():
    """Combined workflow: no Oxford job (10-30 s in KAP's single slot) when the router chose the greeting path."""
    c = cfg([["in", "entry", "", ""], ["r", "router", "Router", ""], ["ind", "agent", "ind_agent", ""], ["doc", "agent", "doc_agent", ""],
             ["x", "agent", "writer", ""], ["out", "output", "", ""]],
            [["in", "r", "seq", "", ""], ["r", "ind", "cond", "inflation, prices", ""], ["r", "doc", "cond", "hello | thanks", ""],
             ["r", "x", "seq", "except doc", ""], ["ind", "out", "seq", "", ""], ["doc", "out", "seq", "", ""], ["x", "out", "seq", "", ""]])
    assert graph.except_of(["r", "x", "seq", "except doc, f1", ""]) == {"doc", "f1"} and graph.except_of(["r", "x", "seq", "", ""]) == set()
    steps = {n[0]: Step(n[0], n[1], n[2]) for n in c["nodes"]}
    steps["in"].status = "done"
    steps["r"].status, steps["r"].chosen = "done", ["doc"]
    assert graph.advance(c, steps) == (["doc"], ["ind", "x"])  # the greeting: x is skipped
    steps["r"].chosen = ["ind"]
    assert graph.advance(c, steps) == (["ind", "x"], ["doc"])


# ---------------------------------------------------------------- the four of 9 Dec 2026: template from the facts, points rule, "Did you mean?", streaming
from kap_platform.workflows import choice, decide, template  # noqa: E402

M_FACTS = '{"indicators": [{"name": "Inflation", "unit": "%", "frequency": "M", "decimals": 2, "values": [{"period": "2026-03-01", "value": "4.1694", "yoy_pp": "0.52"}]}]}'


def test_template_from_the_facts():
    t = template.render(json.loads(M_FACTS))
    assert t == "ASK AI could not phrase a full answer. SCEAI's figures:\nInflation: 4.17% in March 2026"
    ar = template.render(json.loads(M_FACTS), "Arabic")
    assert ar.startswith("لم يتمكن ASK AI") and "Inflation: 4.17% في مارس 2026" in ar
    f = {"indicators": [{"name": "Real GDP", "unit": "Bn QAR", "unit_ar": "مليار ريال", "frequency": "Q", "decimals": 1,
                         "values": [{"period": "2025-10-01", "value": "185.17", "target": "190", "flag": "needs review"}]}], "not_found": "No value for 2026 yet."}
    assert template.render(f) == ("ASK AI could not phrase a full answer. SCEAI's figures:\nReal GDP: 185.2 Bn QAR in Q4 2025 (target 190 Bn QAR; needs review)\n"
                                  "No value for 2026 yet.")
    assert "Real GDP: 185.2 مليار ريال في الربع الرابع 2025 (المستهدف 190 مليار ريال؛ قيد المراجعة)" in template.render(f, "Arabic")
    trend = {"indicators": [{"name": "Real GDP", "unit": "Bn QAR", "frequency": "A", "decimals": 1, "values": [{"period": "2023-01-01", "value": "696.697"}, {"period": "2025-01-01", "value": "736.638"}],
                             "summary": {"first": {"period": "2023-01-01", "value": "696.697"}, "last": {"period": "2025-01-01", "value": "736.638"},
                                         "highest": {"period": "2025-01-01", "value": "736.638"}, "lowest": {"period": "2023-01-01", "value": "696.697"}, "change": "39.941"}}],
             "candidates": ["Real GDP", "Nominal GDP"]}
    assert template.render(trend).splitlines()[1:] == ["Real GDP from 2023 to 2025: 696.7 Bn QAR in 2023, 736.6 Bn QAR in 2025; highest 736.6 Bn QAR in 2025, lowest 696.7 Bn QAR in 2023.",
                                                       "Did you mean Real GDP or Nominal GDP?"]
    assert template.render({"indicators": []}) is None and template.render(None) is None


def test_fallback_writes_the_facts_when_the_composer_fails(env):
    c = {**CHECKED, "np": {"a": {"retries": "0"}, "v": {"check": "Numbers match the source data"}, "fb": {"text": "Could not confirm.", "facts": "1"}}}
    run = start(env, c)
    tick(env, run["id"])
    env["kap"].finish("ind_agent", M_FACTS)
    tick(env, run["id"])
    env["kap"].finish("writer", "Inflation was 4.71% in March 2026.")  # a figure not in the facts: the check fails
    tick(env, run["id"])
    r = get(env, run["id"])
    fb = next(s for s in r["steps"] if s["node_id"] == "fb")
    assert r["status"] == "succeeded" and r["fallback_used"] and r["answer"] == "ASK AI could not phrase a full answer. SCEAI's figures:\nInflation: 4.17% in March 2026"
    assert fb["note"].startswith("Answer written from the facts (template) because Numeric verifier:")
    # the question in Arabic: the template in Arabic
    run = start(env, c, input="ما هو معدل التضخم في مارس 2026؟")
    tick(env, run["id"])
    env["kap"].finish("ind_agent", M_FACTS)
    tick(env, run["id"])
    env["kap"].finish("writer", "4.71%")
    tick(env, run["id"])
    assert get(env, run["id"])["answer"].startswith("لم يتمكن ASK AI من صياغة إجابة كاملة")
    # no facts (the data step failed): the fixed text as before
    run = start(env, {**c, "edges": c["edges"] + [["a", "fb", "fallback", "", ""]]})
    tick(env, run["id"])
    env["kap"].finish("ind_agent", None, status="failed", error="x")
    tick(env, run["id"])
    tick(env, run["id"])
    assert get(env, run["id"])["answer"] == "Could not confirm."


def test_percentage_points_are_not_written_as_percent():
    ev = "[Indicator details] " + M_FACTS
    q = "How has inflation changed?"
    assert decide.check_numbers("Inflation rose 0.52% year on year to 4.17% in March 2026.", q, ev) == (False, "written with % but the source gives it in percentage points: 0.52")
    assert decide.check_numbers("Inflation rose 0.52 percentage points year on year to 4.17% in March 2026.", q, ev)[0] is True
    assert decide.check_numbers("ارتفع التضخم ٠٫٥٢٪ ليبلغ ٤٫١٧٪ في مارس 2026.", q, ev)[0] is False
    # a figure that is both a rate and a change in points may carry the sign
    both = ev.replace('"yoy_pp": "0.52"', '"yoy_pp": "4.1694"')
    assert decide.check_numbers("Inflation was 4.17%, up 4.17% on the year.", q, both)[0] is True
    # the change of a rate (summary.change) is in points too; its change_pct is per cent
    trend = '[Indicator series] {"indicators": [{"name": "Inflation", "unit": "%", "values": [], "summary": {"change": "1.2", "change_pct": "40"}}]}'
    assert decide.check_numbers("It rose by 1.2% over the period.", q, trend)[0] is False
    assert decide.check_numbers("It rose by 1.2 points (40%) over the period.", q, trend)[0] is True
    assert decide.percent_figures("4.17 percent, 2.9 per cent, ٣٫١٪, 1,569.5%") == ["4.17", "2.9", "3.1", "1569.5"]


FIND = {"tool": "find_indicator", "input": {"text": "GDP"}, "output": [
    {"indicator_id": "u1", "external_id": GDP, "name_en": "Real GDP", "name_ar": "الناتج المحلي الإجمالي الحقيقي", "frequency": "A"},
    {"indicator_id": "u2", "external_id": GDP.replace(".a.", ".q."), "name_en": "Real GDP", "frequency": "Q"},
    {"indicator_id": "u3", "external_id": "cms.0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f.a.overall", "name_en": "Nominal GDP", "name_ar": "الناتج المحلي الإجمالي الاسمي", "frequency": "A"},
    {"indicator_id": "u4", "external_id": "cms.1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f.a.overall", "name_en": "Non-Hydrocarbon Real GDP", "frequency": "A"},
    {"indicator_id": "u5", "external_id": "cms.2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f2f.a.overall", "name_en": "Debt to GDP Ratio", "frequency": "A"},
]}
GDP_LATEST = json.loads(GDP_FACTS)


def test_did_you_mean_rule():
    found = choice.found_indicators([FIND])
    assert [f["name"] for f in found] == ["Real GDP", "Nominal GDP", "Non-Hydrocarbon Real GDP", "Debt to GDP Ratio"]  # A and Q of Real GDP once
    out, names = choice.apply(GDP_LATEST, [FIND], "What is GDP in 2025?")
    assert names == ["Real GDP", "Nominal GDP"] and out["candidates"] == names and out["indicators"] == GDP_LATEST["indicators"]
    for q in ("What is Real GDP in 2025?", "What is nominal GDP?", "How is the economy doing?"):
        assert choice.apply(GDP_LATEST, [FIND], q)[1] == [], q
    # Arabic: compared with the Arabic names when find_indicator gives them
    assert choice.apply(GDP_LATEST, [FIND], "ما هو الناتج المحلي الإجمالي في 2025؟")[1] == ["Real GDP", "Nominal GDP"]
    assert choice.apply(GDP_LATEST, [FIND], "ما هو الناتج المحلي الإجمالي الحقيقي؟")[1] == []
    assert choice.apply(GDP_LATEST, [], "What is GDP?")[1] == []


def test_did_you_mean_never_offers_a_benchmark_or_a_demo():
    """9 Dec 2026 on the stand: "Did you mean Inflation or Inflation (Singapore)?" A country benchmark of
    the same indicator, a demo or test entry, or a bracketed variant of the pick is never a candidate."""
    cpi = "cms.e4293295fb4346b07ac508dec461c23d.m.overall"
    find = {"tool": "find_indicator", "output": [
        {"external_id": cpi, "name_en": "Inflation", "frequency": "M"},
        {"external_id": cpi.replace(".overall", ".singapore"), "name_en": "Inflation (Singapore)", "frequency": "M"},
        {"external_id": "cms.a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1.m.overall", "name_en": "Inflation (Saudi Arabia)", "frequency": "M"},  # no country in the id
        {"external_id": "cms.b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2.a.overall", "name_en": "Inflation Demo", "frequency": "A"},
        {"external_id": "cms.c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3.a.overall", "name_en": "Inflation Target", "frequency": "A"},
    ]}
    facts = {"indicators": [{"name": "Inflation", "unit": "%", "external_id": cpi, "values": [{"period": "2026-04-01", "value": "2.6"}]}]}
    assert choice.is_benchmark(cpi.replace(".overall", ".singapore")) and not choice.is_benchmark(cpi)
    assert choice.is_benchmark("x", "United Arab Emirates") and not choice.is_benchmark("x", "Overall")
    assert [f["name"] for f in choice.found_indicators([find]) if f["country"]] == ["Inflation (Singapore)"]
    # the one real alternative ("Inflation Target") is still offered
    assert choice.apply(facts, [find], "What is the latest inflation rate?")[1] == ["Inflation", "Inflation Target"]
    without = {**find, "output": [r for r in find["output"] if r["name_en"] != "Inflation Target"]}
    assert choice.apply(facts, [without], "What is the latest inflation rate?")[1] == []


def test_platform_step_retries_an_arabic_sentence_under_an_english_answer(env):
    """9 Dec 2026 on the stand: for "What is the latest inflation rate?" the composer wrote the answer in
    English and the "Did you mean" question in Arabic. A reply must be in the message's language throughout."""
    assert graph.wrong_language("What is GDP?", "GDP: 736.6 Bn QAR.\n\nهل تقصد الناتج المحلي الإجمالي الحقيقي أم الناتج المحلي الإجمالي الاسمي؟") == "mostly Arabic in a reply to an English message"
    assert graph.wrong_language("What is GDP?", "Real GDP was 736.6 Bn QAR in 2025. Did you mean Real GDP or GDP?") is None
    # a name in the other language is fine (the about agent gives SCEAI's Arabic name in an English greeting)
    assert graph.wrong_language("Hello", "Hello! I am ASK AI, the assistant of SCEAI (المجلس الأعلى للشؤون الاقتصادية والاستثمار). I can help with Qatar's economic indicators and SCEAI's articles.") is None
    assert graph.wrong_language("ما هو الناتج المحلي الإجمالي؟", "بلغ الناتج المحلي الإجمالي الحقيقي 736.6 مليار ريال قطري في 2025. هل تقصد Real GDP أم GDP؟") is None
    assert graph.wrong_language("ما هو الناتج المحلي الإجمالي؟", "Real GDP was 736.6 Bn QAR in 2025.") == "mostly English in a reply to an Arabic message"
    assert graph.wrong_language("سلام", "สวัสดีค่ะ") == "another script than Arabic or Latin"
    assert graph.wrong_language("What is GDP?", "") is None and graph.wrong_language("ما هو؟", "736.6") is None
    db, model = env["db"], env["model"]
    db["prompts"] = {"writer": ["You write the answer."]}
    c = {**SEQ, "nodes": [n if n[0] != "a" else ["a", "agent", "writer", ""] for n in SEQ["nodes"]], "np": {"a": {"run": "platform", "lang": "request", "retries": "1"}}}
    model.agent_reply = ["Inflation: 2.6%.\n\nهل تقصد التضخم أم التضخم (سنغافورة)؟ يمكنك أيضاً السؤال عن مؤشر آخر.", "Inflation was 2.6% in April 2026. Did you mean Inflation or Inflation Target?"]
    run = start(env, c, input="What is the latest inflation rate?")
    tick(env, run["id"])
    a = next(s for s in get(env, run["id"])["steps"] if s["node_id"] == "a")
    assert a["status"] == "done" and a["output"].startswith("Inflation was 2.6% in April 2026. Did you mean") and "after 1 retry" in a["note"]


CHOICE = cfg(
    [["in", "entry", "", ""], ["a", "agent", "ind_agent", ""], ["ch", "tool", "Did you mean?", "indicator_choice"], ["b", "agent", "writer", ""], ["out", "output", "", ""]],
    [["in", "a", "seq", "", ""], ["a", "ch", "seq", "", ""], ["ch", "b", "seq", "", ""], ["b", "out", "seq", "", ""]],
    np={"b": {"run": "platform"}},
)


def test_did_you_mean_step_waits_for_the_trace(env):
    env["db"]["prompts"] = {"writer": ["You write the answer."]}
    run = start(env, CHOICE, input="What is GDP in 2025?", trigger="app")
    tick(env, run["id"])
    job = env["kap"].finish("ind_agent", GDP_FACTS)
    env["db"]["job_data"] = {job["id"]: {"ready": False, "tools": []}}
    out = tick(env, run["id"])
    ch = next(s for s in get(env, run["id"])["steps"] if s["node_id"] == "ch")
    assert ch["status"] == "pending" and ch["note"].startswith("Waiting for the data step's trace") and out["status"] == "running"  # polled again
    env["db"]["job_data"][job["id"]] = {"ready": True, "tools": [FIND]}
    tick(env, run["id"])
    r = get(env, run["id"])
    ch = next(s for s in r["steps"] if s["node_id"] == "ch")
    assert ch["status"] == "done" and ch["note"] == "The question could mean Real GDP or Nominal GDP; the composer asks which."
    assert json.loads(ch["output"])["candidates"] == ["Real GDP", "Nominal GDP"] and '"candidates": ["Real GDP", "Nominal GDP"]' in env["model"].calls[-1][1]["content"]
    assert r["status"] == "succeeded"
    # the trace never comes: after the wait the facts pass on unchanged
    run = start(env, CHOICE, input="What is GDP in 2025?")
    tick(env, run["id"])
    job = env["kap"].finish("ind_agent", GDP_FACTS)
    env["db"]["job_data"][job["id"]] = {"ready": False, "tools": []}
    tick(env, run["id"])
    env["db"]["steps"][run["id"]]["ch"].started_at = runner._now() - timedelta(seconds=9)
    tick(env, run["id"])
    ch = next(s for s in get(env, run["id"])["steps"] if s["node_id"] == "ch")
    assert ch["status"] == "done" and ch["output"] == GDP_FACTS and "was not ready after 9 s" in ch["note"]
    # one indicator fits: unchanged, and says so
    run = start(env, CHOICE, input="What is Real GDP in 2025?")
    tick(env, run["id"])
    job = env["kap"].finish("ind_agent", GDP_FACTS)
    env["db"]["job_data"][job["id"]] = {"ready": True, "tools": [FIND]}
    tick(env, run["id"])
    ch = next(s for s in get(env, run["id"])["steps"] if s["node_id"] == "ch")
    assert ch["output"] == GDP_FACTS and ch["note"] == "One indicator fits the question among the 4 found. Passed on unchanged."


def test_streamed_platform_step_publishes_its_words(env):
    db, model = env["db"], env["model"]
    db["prompts"] = {"writer": ["You write the answer."]}
    c = {**REWRITE, "np": {"b": {"run": "platform", "stream": "1"}, "v": {"check": "Numbers match the source data", "rewrite": "1"}}}
    model.agent_reply = ["Inflation rose by 0.52 points to 4.17% in March 2026, which is a figure nobody gave.", "Inflation was 4.17% in March 2026."]
    run = start(env, c, trigger="app")
    tick(env, run["id"])
    env["kap"].finish("ind_agent", FACTS)
    tick(env, run["id"])
    r = get(env, run["id"])
    assert r["status"] == "succeeded" and r["answer"] == "Inflation was 4.17% in March 2026." and model.streamed == 2
    evs = [e for e in db["events"] if e["run"] == run["id"]]
    kinds = [e["ev"] for e in evs]
    first_end = kinds.index("replace")
    assert "".join(e["text"] for e in evs[:first_end] if e["ev"] == "delta") == "Inflation rose by 0.52 points to 4.17% in March 2026, which is a figure nobody gave."
    assert "".join(e["text"] for e in evs[first_end:] if e["ev"] == "delta") == "Inflation was 4.17% in March 2026."
    assert all(len(e["text"]) <= 60 and (e["text"].endswith((" ", ".")) ) for e in evs if e["ev"] == "delta")
    assert {e["ev"] for e in evs} == {"step", "delta", "replace", "end"} and evs[-1] == {"ev": "end", "status": "succeeded", "run": run["id"]}
    assert [e["status"] for e in evs if e["ev"] == "step" and e["step"] == "b"] == ["done", "done"] and all(e["label"] == "writer" for e in evs if e["ev"] == "delta")
    # not streamed without the setting: no delta events
    model.agent_reply = "Inflation was 4.17% in March 2026."
    run = start(env, REWRITE)
    tick(env, run["id"])
    env["kap"].finish("ind_agent", FACTS)
    tick(env, run["id"])
    assert not any(e["ev"] == "delta" for e in db["events"] if e["run"] == run["id"]) and model.streamed == 2


def test_run_events_endpoint(env):
    run = start(env, SEQ)
    tick(env, run["id"])
    env["kap"].finish("ind_agent", "4.17%")
    tick(env, run["id"])
    env["kap"].finish("writer", "Inflation was 4.17%.")
    tick(env, run["id"])
    r = env["c"].get(f"{BASE}/workflow-runs/{run['id']}/events", headers=AUTH)
    assert r.status_code == 200 and r.headers["content-type"].startswith("text/event-stream")
    frames = [f for f in r.text.split("\n\n") if f]
    assert frames[0].startswith("event: run\ndata: ") and json.loads(frames[0].split("\n", 1)[1][6:])["status"] == "succeeded"
    assert frames[1] == 'event: end\ndata: {"status": "succeeded"}'
    assert env["c"].get(f"{BASE}/workflow-runs/{uuid.uuid4()}/events", headers=AUTH).status_code == 404
