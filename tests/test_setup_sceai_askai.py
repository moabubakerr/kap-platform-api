"""The Ask AI setup script's workflows pass the platform's own graph checks, and its test sets parse."""
import importlib.util
import pathlib

import pytest

from kap_platform.workflows import graph

ROOT = pathlib.Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("setup_sceai_askai", ROOT / "scripts" / "setup_sceai_askai.py")
setup = importlib.util.module_from_spec(spec)
spec.loader.exec_module(setup)

AGENTS = ["Economic_Indicator_Data_Agent", "Composer_Agent", "Article_Agent", "Fallback_Agent", "Follow_up_Suggestions", "Oxford_Economics_Connector", "Reader_Agent"]


@pytest.mark.parametrize("build", [setup.wf_main, setup.wf_combined, setup.wf_oxford])
def test_workflows_are_valid(build):
    cfg = build()["cfg"]
    assert graph.problems(cfg, AGENTS) == []
    used = {n[2] for n in cfg["nodes"] if n[1] == "agent"}
    assert used <= set(AGENTS)
    # every agent step either has a failure path or is allowed to fail on its own
    for n in cfg["nodes"]:
        if n[1] == "agent":
            assert graph.failure_handled(cfg, n[0]) or cfg["np"].get(n[0], {}).get("onErr") == "Continue without this result", n


def test_follow_ups_run_alongside_the_answer():
    cfg = setup.wf_main()["cfg"]
    into = {e[1]: [] for e in cfg["edges"]}
    for e in cfg["edges"]:
        into[e[1]].append(e[0])
    assert sorted(into["a5"]) == ["a3", "o1"]  # after the data step or the overview, not after the check: the answer does not wait for it
    outs = [e[0] for e in cfg["edges"] if e[1] == "out"]
    assert outs.index("v1") < outs.index("a5")  # the answer is the first part, the follow-ups after it


def test_unknown_agent_is_reported():
    assert any("no such agent" in p for p in graph.problems(setup.wf_main()["cfg"], AGENTS[1:]))


def test_sceai_part_comes_before_oxford():
    edges = [e for e in setup.wf_combined()["cfg"]["edges"] if e[1] == "out"]
    assert [e[0] for e in edges].index("v1") < [e[0] for e in edges].index("ox")


def test_agents_match_the_workflows():
    class FakeApi:
        def kap_all(self, path):
            return [{"name": "sceai_indicators_oxford", "allowed_tools": ["oxford_economic_data", "oxford_economic_analysis", "find_indicator"]}]

    specs = setup.agent_specs(FakeApi())
    assert [s["name"] for s in specs] == AGENTS
    by = {s["name"]: s for s in specs}
    assert by["Oxford_Economics_Connector"]["allowed_tools"] == ["oxford_economic_analysis", "oxford_economic_data"]
    assert "get_time_series" not in by["Economic_Indicator_Data_Agent"]["allowed_tools"]
    assert all(len(s["system_prompt"]) <= 8192 and len(s["collections"]) <= 2 for s in specs)
    # "Read this for me": no tools, no collections; retells the checked answer in the SCEAI path only
    assert by["Reader_Agent"]["allowed_tools"] == [] and by["Reader_Agent"]["collections"] == []
    assert "Reader_Agent" not in {n[2] for n in setup.wf_oxford()["cfg"]["nodes"]}


@pytest.mark.parametrize("build", [setup.wf_main, setup.wf_combined])
def test_article_answer_is_checked_for_citations(build):
    cfg = build()["cfg"]
    article = next(n[0] for n in cfg["nodes"] if n[2] == "Article_Agent")
    assert [e[1] for e in cfg["edges"] if e[0] == article and e[2] == "seq"] == ["c1"]  # never straight to the answer
    assert cfg["np"]["c1"] == {"rt": "validate", "check": "Every statement has a citation", "onFail": "Use the fallback"}
    assert ["c1", "out", "seq", "", ""] in cfg["edges"] and ["c1", "f2", "fallback", "failed", ""] in cfg["edges"]


def test_combined_oxford_is_not_asked_an_unrelated_question():
    """"Not about the economy" (f5): Oxford's step is skipped and its half answers "Oxford out of scope" (fo);
    forecasts and other countries (f3) still go to Oxford."""
    cfg = setup.wf_combined()["cfg"]
    assert ["r1", "ox", "seq", "except f5", ""] in cfg["edges"]
    assert graph.except_of(["r1", "ox", "seq", "except f5", ""]) == {"f5"}
    conds = {e[1]: e[3] for e in cfg["edges"] if e[0] == "r1" and e[2] == "cond"}
    assert conds["f3"] == setup.COND_FORECAST and conds["f5"] == setup.COND_UNRELATED
    assert ["f5", "fo", "seq", "", ""] in cfg["edges"] and ["fo", "out", "seq", "", ""] in cfg["edges"]
    assert cfg["np"]["fo"]["text"] == setup.OXFORD_SCOPE_TEXT and "oxford" in graph.label_of(next(n for n in cfg["nodes"] if n[0] == "fo")).lower()
    assert "unrelated" in dict(setup.ROUTER_EXAMPLES).values() and cfg["np"]["r1"]["examples"].count("=> f5") == 3


@pytest.mark.parametrize("build", [setup.wf_main, setup.wf_combined])
def test_reader_retells_the_checked_answer_alongside_it(build):
    cfg = build()["cfg"]
    assert [n for n in cfg["nodes"] if n[2] == "Reader_Agent"] == [["rd", "agent", "Reader_Agent", ""]]
    assert [e[0] for e in cfg["edges"] if e[1] == "rd"] == ["v1"]  # after the Answer Checker: never a rejected answer
    outs = [e[0] for e in cfg["edges"] if e[1] == "out"]
    assert outs.index("v1") < outs.index("rd")  # the answer is the first part, the reading after it
    assert "ox" not in cfg["np"] or not any(e[0] == "ox" and e[1] == "rd" for e in cfg["edges"])  # not on Oxford's half
    assert cfg["np"]["rd"]["run"] == "platform" and cfg["np"]["rd"]["onErr"] == "Continue without this result"
    assert '{"reading"' in setup.READER_PROMPT


def test_oxford_tools_are_never_guessed():
    class Api:
        def __init__(self, agents):
            self.agents = agents

        def kap_all(self, path):
            return self.agents

    # an Oxford agent with differently named tools: take its tools, minus SCEAI's own
    oxf = Api([{"name": "sceai_indicators_oxford", "allowed_tools": ["oe_series", "oe_forecast", "find_indicator", "hybrid_search"]}])
    assert setup.oxford_tools(oxf) == ["oe_forecast", "oe_series"]
    # no agent uses them yet: SCEAI's own Oxford tool names
    assert setup.oxford_tools(Api([{"name": "x", "allowed_tools": ["find_indicator"]}])) == ["oxford_economic_analysis", "oxford_economic_data"]


class RecordingApi:
    tenant, dry = "t-1", False

    def __init__(self, providers):
        self.providers, self.calls = providers, []

    def kap_all(self, path):
        return self.providers

    def kap(self, method, path, body=None, params=None):
        self.calls.append((method, path, body))
        return {"status": "ok"}


PROVIDERS = [{"id": "p1", "name": "agent_default", "model_type": "chat", "base_url": "http://sceai-stand-vllm:8000/v1"},
             {"id": "p2", "name": "chat_default", "model_type": "chat", "base_url": "http://sceai-stand-vllm:8000/v1"},
             {"id": "p3", "name": "embed_default", "model_type": "embedding", "base_url": "http://sceai-stand-ollama:11434/v1"}]


def test_use_gateway_changes_only_agent_defaults_base_url():
    api = RecordingApi(PROVIDERS)
    assert setup.check_models(api, setup.DEFAULT_GATEWAY)
    # KAP's provider check wrongly says "unreachable" for the gateway, so it is not called
    assert api.calls == [("PATCH", "model-providers/p1", {"settings": {"base_url": "http://platform-gateway:8090/t/t-1/p/agent_default/v1"}})]


def test_without_use_gateway_nothing_changes():
    api = RecordingApi(PROVIDERS)
    assert setup.check_models(api)
    assert api.calls == []
    # already through the gateway: nothing to do either
    api = RecordingApi([{**PROVIDERS[0], "base_url": "http://platform-gateway:8090/t/t-1/p/agent_default/v1"}] + PROVIDERS[1:])
    assert setup.check_models(api, setup.DEFAULT_GATEWAY) and api.calls == []


class IngestApi(RecordingApi):
    def kap(self, method, path, body=None, params=None):
        self.calls.append((method, path, body))
        return {"items": []} if method == "GET" else {"id": "job-1"}


def test_a_rerun_never_restarts_ingestion():
    pipes = {"askai_ind_pipe": {"id": "p1"}, "askai_art_pipe": {"id": "p2"}}
    colls = {"askai_indicators": {"id": "c1"}, "askai_articles": {"id": "c2"}}
    api = IngestApi([])
    setup.start_ingest(api, pipes, colls)
    assert not [c for c in api.calls if c[0] == "POST"]
    # a collection created in this run gets its first run; --ingest starts one for every collection
    setup.start_ingest(api, pipes, {**colls, "askai_articles": {"id": "c2", "_created": True}})
    assert [c[1] for c in api.calls if c[0] == "POST"] == ["pipelines/p2/run"]
    api.calls.clear()
    setup.start_ingest(api, pipes, colls, force=True)
    assert [c[1] for c in api.calls if c[0] == "POST"] == ["pipelines/p1/run", "pipelines/p2/run"]


def test_existing_data_sources_are_not_changed():
    conns = [{"id": n, "name": n, "is_active": True, "settings": {"sync": {"interval": "P1D"}}, "config": {"bucket_name": "askai-poc"}}
             for n in ("askai_ind_s3", "askai_art_s3")]
    api = IngestApi(conns)
    setup.ensure_connectors(api, "http://s3:9000", "a", "b")
    assert [c for c in api.calls if c[0] == "PATCH"] == []


def test_articles_are_checked_once_a_day():
    # KAP refuses sync intervals over 1 day ("less than or equal to 1 day")
    by = {s[0]: s for s in setup.SOURCES}
    assert by["askai_art_s3"][3] == setup.DAILY == "P1D"
    assert setup.connector_body("askai_art_s3", "articles/", "**/*.docx", setup.DAILY, "http://s3:9000", "a", "b")["settings"]["sync"] == {"interval": "P1D"}


@pytest.mark.parametrize("file", ["eval_askai_workflow.csv", "eval_askai_combined.csv"])
def test_test_sets_parse(file):
    cases = setup.cases_from_csv(ROOT / "samples" / "askai_poc" / file)
    assert cases and all(c["question"] for c in cases)
    assert all(isinstance(c["must_include"], list) for c in cases)
    assert any(len(c["must_include"]) > 1 for c in cases)  # ";" splits terms


def test_only_agents_without_tools_run_on_the_platform():
    class FakeApi:
        def kap_all(self, path):
            return [{"name": "sceai_indicators_oxford", "allowed_tools": ["oxford_economic_data"]}]

    specs = {s["name"]: s for s in setup.agent_specs(FakeApi())}
    for build in (setup.wf_main, setup.wf_combined):
        cfg = build()["cfg"]
        direct = {n[2] for n in cfg["nodes"] if n[1] == "agent" and cfg["np"].get(n[0], {}).get("run") == "platform"}
        assert direct == ({"Composer_Agent", "Follow_up_Suggestions", "Fallback_Agent", "Reader_Agent"} if build is setup.wf_main else {"Composer_Agent", "Fallback_Agent", "Reader_Agent"})
        assert all(not specs[a]["allowed_tools"] and not specs[a]["collections"] for a in direct)


def test_oxford_queues_behind_the_sceai_data_step():
    """SCEAI runs one KAP agent job at a time: Oxford starts with the data step (after the router), and
    the data step comes first in the node list, so it is submitted to KAP first."""
    cfg = setup.wf_combined()["cfg"]
    assert [(e[0], e[3]) for e in cfg["edges"] if e[1] == "ox"] == [("r1", "except f5")]  # every question but one about nothing economic (greetings included, 9 Dec 2026)
    order = [n[0] for n in cfg["nodes"]]
    assert order.index("a1") < order.index("ox")


def test_oxford_failure_answers_in_the_oxford_half():
    """Oxford's MCP server failing (ConnectError, McpError) left combined answers without an Oxford half; a
    fallback labelled with "Oxford" now says it is unavailable, and the Ask AI app files it under Oxford."""
    cfg = setup.wf_combined()["cfg"]
    fb = [e[1] for e in cfg["edges"] if e[0] == "ox" and e[2] == "fallback"]
    assert fb == ["f4"] and "oxford" in next(n[2] for n in cfg["nodes"] if n[0] == "f4").lower()
    assert cfg["np"]["f4"]["text"] == setup.OXFORD_DOWN_TEXT and "onErr" not in cfg["np"]["ox"]
    assert cfg["np"]["f4"]["text_a5"] == setup.OXFORD_GREETING_TEXT  # Oxford down on a greeting: the agent introduces itself
    assert not any(e[0] == "ox" and e[1] == "f2" for e in cfg["edges"])  # SCEAI's own fallback is not involved


def test_composer_prompt_has_no_example_figures():
    """8 Dec 2026: the composer wrote 2.62 (its rounding example "2.6162 becomes 2.62") into an answer about
    GDP growth; the numeric check failed it. Its prompt describes the rules without concrete figures or years."""
    import re
    assert not re.findall(r"\d+\.\d+|\b(19|20)\d\d\b", setup.COMPOSER_PROMPT)


@pytest.mark.parametrize("build", [setup.wf_main, setup.wf_combined])
def test_router_examples_point_at_its_paths(build):
    from kap_platform.workflows import decide
    cfg = build()["cfg"]
    r1 = cfg["np"]["r1"]
    options = graph.route_options(cfg, "r1")
    assert len(decide.examples_of(r1["examples"], options)) == len(setup.ROUTER_EXAMPLES)
    # the follow-up is rewritten by its own step, before the router (shown in the designer and the run)
    assert ["in", "q1", "seq", "", ""] in cfg["edges"] and ["q1", "r1", "seq", "", ""] in cfg["edges"] and "rewrite" not in r1
    # 10 Dec 2026: a chart or diagram of an indicator is a data question, not out of scope
    data = next(i + 1 for i, (_, cond) in enumerate(options) if cond == setup.COND_DATA)
    assert "chart, graph, diagram" in setup.COND_DATA and "chart" in setup.DATA_PROMPT
    charts = [(q, n) for q, n in decide.examples_of(r1["examples"], options) if "chart" in q.lower() or "diagram" in q.lower()]
    assert len(charts) == 2 and all(n == data for _, n in charts)


def test_regression_set_parses_and_runs_on_ask_ai_only():
    """The cases fixed on 8 Dec 2026, evaluated against askai_workflow (--eval-workflow askai_workflow)."""
    cases = setup.cases_from_csv(ROOT / "samples" / "askai_poc" / "eval_askai_regression.csv")
    assert len(cases) == 23 and all(c["question"] and c["expected"] and c["tags"] for c in cases)
    arabic = [c for c in cases if "arabic" in c["tags"]]
    assert len(arabic) == 6
    # every figure the set requires is one KAP returned on the stand (Real GDP, inflation, non-hydrocarbon exports)
    import re
    known = {"185.2", "185.17", "2.6", "736.6", "715.9"}
    figures = {alt.strip() for c in cases for item in c["must_include"] for alt in item.split("|") if re.fullmatch(r"\d+\.\d+", alt.strip())}
    assert figures == known


def test_features_set_covers_the_9_dec_features():
    """The features of 9 Dec 2026 (percentage points, the template from the facts, the reply language), each
    with English and Arabic questions. "Did you mean?" was removed the same day: a bare indicator name
    ("What is GDP?") gets a plain answer with no question back."""
    from kap_platform.evals import score
    cases = setup.cases_from_csv(ROOT / "samples" / "askai_poc" / "eval_askai_features.csv")
    assert len(cases) == 20 and all(c["question"] and c["expected"] and c["tags"] for c in cases)
    by_tag = lambda t: [c for c in cases if t in c["tags"]]
    assert len(by_tag("plain")) >= 6 and len(by_tag("points")) >= 6 and len(by_tag("template")) >= 4
    assert any("arabic" in c["tags"] for c in by_tag("plain")) and any("arabic" in c["tags"] for c in by_tag("points"))
    assert all(any("did you mean" in t or "هل تقصد" in t for t in c["must_not_include"]) for c in by_tag("plain"))
    # the checks accept the template's own wording ("Inflation: 2.98% in Q1 2026")
    from kap_platform.workflows import template
    q1 = next(c for c in by_tag("template") if "quarterly" in c["tags"] and "arabic" not in c["tags"])
    assert all(c["ok"] for c in score.run_checks(template.HEAD + "\nInflation: 2.98% in Q1 2026", q1["must_include"], q1["must_not_include"]))
    # a points case fails an answer that writes the points with a % sign only through the judge: the numeric
    # terms ignore %, so each points case requires the words instead
    assert all(any("points" in t or "نقطة" in t for t in c["must_include"]) for c in by_tag("points") if "growth_is_percent" not in c["tags"])
    assert ("Ask AI · 9 Dec features", "eval_askai_features.csv", "askai_workflow") in setup.EVAL_SETS


def test_the_workflows_have_no_did_you_mean_step():
    """Removed on 9 Dec 2026 at the user's request (it offered a country benchmark and asked in the wrong
    language); the tool stays available in the designer, the composer prompt has no rule for candidates."""
    for build in (setup.wf_main, setup.wf_combined):
        cfg = build()["cfg"]
        assert not any(n[3] == "indicator_choice" for n in cfg["nodes"])
        data = next(n[0] for n in cfg["nodes"] if n[2] == setup.DATA_AGENT)
        assert [data, "s1", "seq", "", ""] in cfg["edges"]
    assert "candidates" not in setup.COMPOSER_PROMPT


def test_the_workflows_read_as_the_customer_document():
    """9 Dec 2026, management: the workflow and the agents carry the names of "ASK AI POC - how it works"
    (Figures 3 and 4). Agent #2 is one KAP agent; the rule steps are the platform's steps under the document's labels.
    KAP's agent names allow only ^[a-zA-Z0-9_]+$ (its 422 of 9 Dec 2026), so the agents carry the names with underscores."""
    import re
    assert [s["name"] for s in setup.agent_specs(type("A", (), {"kap_all": lambda self, p: []})())] == list(setup.AGENT_NAMES)
    assert all(re.fullmatch(r"[a-zA-Z0-9_]+", n) for n in setup.AGENT_NAMES)
    assert set(setup.RENAMED_FROM.values()) == {"askai_data_agent", "askai_composer_agent", "askai_articles_agent", "askai_about_agent", "askai_followup_agent", "askai_oxford_agent"}
    main = setup.wf_main()
    assert main["n"] == "ASK AI Orchestration Agent"
    labels = {n[2] for n in main["cfg"]["nodes"]}
    assert {"Request queue", "Conversation Memory", "Intent Agent", "Article_Agent", "Economic_Indicator_Data_Agent", "Data Retrieval and Calculation",
            "Facts, Provenance, Chart", "Composer_Agent", "Answer Checker", "Template Fallback", "Follow_up_Suggestions", "Display Answers"} <= labels
    # the same tools and kinds as before: only the words changed
    subs = {n[2]: (n[1], n[3]) for n in main["cfg"]["nodes"]}
    assert subs["Conversation Memory"] == ("tool", "rewrite_question") and subs["Data Retrieval and Calculation"] == ("tool", "indicator_series")
    assert subs["Facts, Provenance, Chart"] == ("tool", "indicator_details") and subs["Answer Checker"] == ("review", "Validation")
    assert subs["Intent Agent"] == ("router", "Conditional") and subs["Template Fallback"] == ("fallback", "Fallback")
    combined = setup.wf_combined()
    assert {"Oxford_Economics_Connector", "Answer Checker", "Template Fallback", "Display Answers"} <= {n[2] for n in combined["cfg"]["nodes"]}
    assert combined["n"].startswith("ASK AI Orchestration Agent")


def test_renaming_an_agent_keeps_it_and_its_prompt_history():
    """An agent found under its old askai_* name is renamed in place (PATCH with the new name) and the platform's
    prompt versions follow it; when KAP ignores the name, the agent is created under the new name instead."""
    class Api:
        def __init__(self, takes_name):
            self.takes_name, self.calls = takes_name, []

        def kap(self, method, path, body=None, params=None):
            self.calls.append((method, path, body))
            if method == "PATCH":
                return {"id": "old", "name": body["name"] if self.takes_name else "askai_composer_agent"}
            return {"id": "new", "name": body["name"]}

        def plat(self, method, path, body=None, params=None):
            self.calls.append((method, path, body))
            return {}

    spec = {"name": "Composer_Agent", "type": "planner_and_executor", "system_prompt": "p", "allowed_tools": [], "collections": []}
    api = Api(True)
    setup.rename_agent(api, {"id": "old", "name": "askai_composer_agent"}, dict(spec))
    assert [c[:2] for c in api.calls] == [("PATCH", "agents/old"), ("POST", "prompt-versions/askai_composer_agent/rename")]
    assert api.calls[0][2]["name"] == "Composer_Agent" and api.calls[1][2] == {"to": "Composer_Agent"}
    api = Api(False)
    setup.rename_agent(api, {"id": "old", "name": "askai_composer_agent"}, dict(spec))
    assert [c[:2] for c in api.calls] == [("PATCH", "agents/old"), ("POST", "agents")]


def test_stream_check_reads_the_run_events(monkeypatch):
    """scripts/stream_check.py follows GET …/events: frames, keep-alive comments and the end."""
    import io
    import urllib.request
    spec2 = importlib.util.spec_from_file_location("stream_check", ROOT / "scripts" / "stream_check.py")
    sc = importlib.util.module_from_spec(spec2)
    spec2.loader.exec_module(sc)
    body = (b'event: run\ndata: {"id": "r1", "status": "running"}\n\n'
            b": keep-alive\n\n"
            b'event: delta\ndata: {"step": "a4", "label": "Composer_Agent", "text": "Real GDP was "}\n\n'
            b'event: delta\ndata: {"step": "a4", "label": "Composer_Agent", "text": "736.6 Bn QAR in 2025."}\n\n'
            b'event: end\ndata: {"status": "succeeded"}\n\n'
            b'event: delta\ndata: {"text": "never read"}\n\n')

    class Resp(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    monkeypatch.setattr(urllib.request, "urlopen", lambda req, timeout=0: Resp(body))
    got = list(sc.events("http://x", "k", "/api/t/t/workflow-runs/r1/events", 5))
    assert [e for e, _ in got] == ["run", "delta", "delta", "end"]
    assert "".join(d["text"] for e, d in got if e == "delta") == "Real GDP was 736.6 Bn QAR in 2025."
