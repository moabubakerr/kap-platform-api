from kap_platform.cleanup import Item, plan, report, to_delete


def items() -> list[Item]:
    return [
        Item("agent", "a1", "sandbox_confidential_agent", [("collection", "sandbox_indicators_confidential"), ("collection", "sandbox_documents_confidential")]),
        Item("agent", "a2", "askai_poc_indicators", [("collection", "sandbox_indicators_confidential")]),
        Item("agent", "a3", "askai_indicators_agent", [("collection", "askai_indicators")]),
        Item("collection", "c1", "sandbox_indicators_confidential", [("connector", "sbx_bucket"), ("pipeline", "indicator_pipeline")]),
        Item("collection", "c2", "sandbox_documents_confidential", [("connector", "sbx_docs"), ("pipeline", "docs_pipeline"), ("entity_type", "Customer")]),
        Item("collection", "c3", "askai_indicators", [("connector", "askai_ind_s3"), ("pipeline", "askai_ind_pipe")]),
        Item("pipeline", "p1", "indicator_pipeline"),
        Item("pipeline", "p2", "docs_pipeline"),
        Item("pipeline", "p3", "askai_ind_pipe"),
        Item("connector", "k1", "sbx_bucket"),
        Item("connector", "k2", "sbx_docs"),
        Item("connector", "k3", "askai_ind_s3"),
        Item("entity_type", "e1", "Customer"),
        Item("mcp_server", "m1", "askai_tools"),
        Item("workflow", "w1", "indicator_answer"),
        Item("eval_set", "s1", "Indicators QA", [("eval_schedule", "Indicators QA · automatic run")]),
        Item("eval_schedule", "sc1", "Indicators QA · automatic run"),
    ]


def test_keeps_sandbox_items_and_what_they_use():
    p = {i.name: i for i in plan(items())}
    # kept by name, and the data sources and pipelines their collections use (whatever their names)
    for n in ["sandbox_confidential_agent", "sandbox_indicators_confidential", "sandbox_documents_confidential", "sbx_bucket", "sbx_docs", "indicator_pipeline", "docs_pipeline"]:
        assert p[n].keep, n
    assert p["sbx_docs"].reason == "used by collection sandbox_documents_confidential"
    # test items go, even an agent that uses a kept collection
    for n in ["askai_poc_indicators", "askai_indicators_agent", "askai_indicators", "askai_ind_pipe", "askai_ind_s3", "indicator_answer", "Indicators QA", "Indicators QA · automatic run"]:
        assert not p[n].keep, n
    # never touched
    assert p["Customer"].keep and p["askai_tools"].keep


def test_keep_names_and_their_dependencies():
    p = {i.name: i for i in plan(items(), keep_names=["askai_indicators_agent", "Indicators QA"])}
    assert p["askai_indicators_agent"].keep and p["askai_indicators"].keep and p["askai_ind_s3"].keep and p["askai_ind_pipe"].keep
    assert p["Indicators QA · automatic run"].keep and p["Indicators QA · automatic run"].reason == "used by test set Indicators QA"


def test_deletes_in_dependency_order_and_reports():
    out = plan(items())
    order = [i.kind for i in to_delete(out)]
    assert order == ["workflow", "eval_schedule", "eval_set", "agent", "agent", "collection", "pipeline", "connector"]
    text = report(out)
    assert "DELETE  askai_ind_s3" in text and "KEEP    sbx_bucket" in text
    assert text.strip().endswith("8 to delete, 9 to keep.")
