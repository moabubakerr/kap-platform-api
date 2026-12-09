#!/usr/bin/env python3
"""Stop everything running in a tenant to free KAP's queue: the active evaluation runs (their open questions
are cancelled with them, KAP jobs included) and the active workflow runs (standard library only).

    python3 scripts/stop_runs.py            # cancel the active evaluation runs and workflow runs in SCEAI
    python3 scripts/stop_runs.py --list     # only show what is running
    python3 scripts/stop_runs.py --evals    # only the evaluation runs
    python3 scripts/stop_runs.py --runs     # only the workflow runs (also the ones Ask AI started)

Stop the setup script first if it is waiting for an evaluation:  pkill -f "setup_sceai_askai.py --finish"
Reads the platform API key from .env (PLATFORM_API_KEYS) like run_timings.py.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys
import urllib.request

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from run_timings import HERE, SCEAI, api_key, get  # noqa: E402

ACTIVE = ("queued", "running", "waiting")


def post(base: str, key: str, path: str) -> dict:
    req = urllib.request.Request(base.rstrip("/") + path, data=b"{}", method="POST",
                                 headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(r.read() or b"{}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--url", default="http://127.0.0.1:8180")
    ap.add_argument("--env", default=str(HERE / ".env"))
    ap.add_argument("--tenant", default=SCEAI)
    ap.add_argument("--list", action="store_true", help="only show what is running")
    ap.add_argument("--evals", action="store_true", help="only the evaluation runs")
    ap.add_argument("--runs", action="store_true", help="only the workflow runs")
    a = ap.parse_args()
    key = api_key(pathlib.Path(a.env))
    if not key:
        print(f"No PLATFORM_API_KEYS in {a.env}")
        return 2
    base = f"/api/t/{a.tenant}"
    both = not a.evals and not a.runs
    stopped = 0
    if both or a.evals:
        evals = [r for r in (get(a.url, key, f"{base}/eval-runs", {"limit": 200}).get("items") or []) if r.get("status") in ACTIVE]
        print(f"{len(evals)} active evaluation run(s)")
        for r in evals:
            s = r.get("summary") or {}
            print(f"  {str(r['id'])[:8]}  {r.get('set_name') or r.get('set_id')}  {r.get('workflow_id') or r.get('agent_id') or ''} {r.get('version') or ''}"
                  f"  {s.get('done') or 0}/{s.get('total') or '?'} questions  {r.get('status')}")
            if not a.list:
                out = post(a.url, key, f"{base}/eval-runs/{r['id']}/cancel")
                print(f"           -> {out.get('status')}")
                stopped += 1
    if both or a.runs:
        runs = [r for r in (get(a.url, key, f"{base}/workflow-runs", {"limit": 200}).get("items") or []) if r.get("status") in ACTIVE]
        print(f"{len(runs)} active workflow run(s)")
        for r in runs:
            print(f"  {str(r['id'])[:8]}  {r.get('workflow_id')} {r.get('version') or ''}  {r.get('trigger')}  {r.get('status')}  {str(r.get('input') or '')[:60]!r}")
            if not a.list:
                out = post(a.url, key, f"{base}/workflow-runs/{r['id']}/cancel")
                print(f"           -> {out.get('status')}")
                stopped += 1
    if not a.list:
        print(f"{stopped} stopped" if stopped else "nothing to stop")
    return 0


if __name__ == "__main__":
    sys.exit(main())
