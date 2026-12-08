#!/usr/bin/env python3
"""The failed questions of recent evaluation runs: why each failed (fact checks, the judge), and the answer
(standard library only).

    python3 scripts/eval_failures.py                               # the latest run of each test set
    python3 scripts/eval_failures.py --workflow askai_workflow     # only that workflow's runs
    python3 scripts/eval_failures.py --run ff2d2ce7                # one run (its id or the start of it)
    python3 scripts/eval_failures.py --all                         # passed questions too

Reads the platform API key from .env (PLATFORM_API_KEYS) like run_timings.py.
"""
from __future__ import annotations

import argparse
import pathlib
import sys
import textwrap

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from run_timings import HERE, SCEAI, api_key, get  # noqa: E402


def show(r: dict, width: int) -> None:
    judge = r.get("judge") or {}
    failed = [c for c in r.get("checks") or [] if not c.get("ok")]
    mark = "PASS" if r.get("passed") else ("ERROR" if r.get("status") == "error" else "FAIL")
    print(f"\n[{mark}] {r.get('question')}")
    if failed:
        print("   checks:  " + "; ".join(f"{'must not contain' if c.get('kind') == 'excludes' else 'missing'} '{c.get('term')}'" for c in failed))
    if judge:
        scores = ", ".join(f"{k} {judge[k]}" for k in ("correctness", "grounding", "completeness") if judge.get(k) is not None)
        print(f"   judge:   {scores}" + (f" · {judge['reason']}" if judge.get("reason") else ""))
    if r.get("reason") or r.get("error"):
        print(f"   reason:  {r.get('error') or r.get('reason')}")
    if r.get("expected"):
        print("   expected: " + textwrap.shorten(str(r["expected"]), width))
    print("   answer:   " + textwrap.shorten(str(r.get("answer") or "(none)"), width))
    if r.get("wf_run_id"):
        print(f"   run:      {r['wf_run_id']}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--url", default="http://127.0.0.1:8180")
    ap.add_argument("--env", default=str(HERE / ".env"))
    ap.add_argument("--tenant", default=SCEAI)
    ap.add_argument("--workflow", default="", help="only this workflow's evaluation runs")
    ap.add_argument("--run", default="", help="one evaluation run: its id, or the start of it")
    ap.add_argument("--all", action="store_true", help="passed questions too")
    ap.add_argument("--width", type=int, default=400, help="characters of each answer shown")
    a = ap.parse_args()
    key = api_key(pathlib.Path(a.env))
    if not key:
        print(f"No PLATFORM_API_KEYS in {a.env}")
        return 2
    base = f"/api/t/{a.tenant}"
    runs = get(a.url, key, f"{base}/eval-runs", {"workflow_id": a.workflow, "limit": 50}).get("items") or []
    if a.run:
        runs = [r for r in runs if str(r["id"]).startswith(a.run)]
    else:  # the newest run of each test set
        seen, latest = set(), []
        for r in runs:
            if r.get("set_id") not in seen:
                seen.add(r.get("set_id"))
                latest.append(r)
        runs = latest
    if not runs:
        print("No evaluation runs found.")
        return 1
    for run in runs:
        full = get(a.url, key, f"{base}/eval-runs/{run['id']}")
        results = full.get("results") or []
        bad = [r for r in results if a.all or not r.get("passed")]
        s = full.get("summary") or {}
        print(f"\n=== {full.get('set_name') or run.get('set_id')} · {full.get('workflow_id') or ''} {full.get('version') or ''} · run {str(run['id'])[:8]}"
              f" · {s.get('passed')}/{s.get('done') or len(results)} passed · {len(bad)} shown")
        for r in sorted(bad, key=lambda r: r.get("position") or 0):
            show(r, a.width)
    return 0


if __name__ == "__main__":
    sys.exit(main())
