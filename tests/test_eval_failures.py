"""scripts/eval_failures.py prints why a question failed."""
import importlib.util
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
spec = importlib.util.spec_from_file_location("eval_failures", ROOT / "scripts" / "eval_failures.py")
ef = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ef)


def test_a_failure_shows_its_checks_judge_and_answer(capsys):
    ef.show({"question": "What is the latest value of Real GDP?", "passed": False, "status": "scored",
             "checks": [{"kind": "includes", "term": "Bn", "ok": False}, {"kind": "excludes", "term": "January 2025", "ok": False},
                        {"kind": "includes", "term": "185.2 | 185.17", "ok": True}],
             "judge": {"correctness": 2, "grounding": None, "completeness": 4, "reason": "Annual figure given as the latest."},
             "expected": "About 185.2 Bn QAR, Q4 2025.", "answer": "Real GDP was 736.64 QAR in January 2025.", "wf_run_id": "r-1"}, 200)
    out = capsys.readouterr().out
    assert "[FAIL] What is the latest value of Real GDP?" in out
    assert "missing 'Bn'; must not contain 'January 2025'" in out and "185.2" not in out.split("checks:")[1].split("\n")[0]
    assert "correctness 2, completeness 4 · Annual figure given as the latest." in out and "run:      r-1" in out
