#!/usr/bin/env python3
"""How long each step of recent workflow runs took (standard library only).

    python3 scripts/run_timings.py                      # last 3 Ask AI runs in SCEAI, any trigger
    python3 scripts/run_timings.py --trigger app -n 5   # only runs Ask AI started
    python3 scripts/run_timings.py --tenant <id> --workflow askai_workflow

Reads the platform API key from .env (PLATFORM_API_KEYS) like setup_sceai_askai.py.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys
import urllib.parse
import urllib.request
from datetime import datetime

HERE = pathlib.Path(__file__).resolve().parent.parent
SCEAI = "a81e92d4-9541-433a-b295-c869b5dbaf17"


def api_key(env: pathlib.Path) -> str:
    for line in env.read_text(encoding="utf-8").splitlines() if env.is_file() else []:
        if line.startswith("PLATFORM_API_KEYS="):
            v = line.split("=", 1)[1].strip().strip("'")  # a JSON list, e.g. ["k1","k2"], or k1,k2
            try:
                keys = json.loads(v)
                return keys[0] if isinstance(keys, list) else str(keys)
            except ValueError:
                return v.strip('"').split(",")[0]
    return ""


def get(base: str, key: str, path: str, params: dict | None = None) -> dict:
    url = base.rstrip("/") + path + ("?" + urllib.parse.urlencode({k: v for k, v in (params or {}).items() if v}) if params else "")
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {key}", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())


def ts(s: str | None) -> datetime | None:
    return datetime.fromisoformat(s.replace("Z", "+00:00")) if s else None


def secs(a: str | None, b: str | None) -> float | None:
    x, y = ts(a), ts(b)
    return (y - x).total_seconds() if x and y else None


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--url", default="http://127.0.0.1:8180")
    ap.add_argument("--env", default=str(HERE / ".env"))
    ap.add_argument("--tenant", default=SCEAI)
    ap.add_argument("--workflow", default="", help="only this workflow id (default: any)")
    ap.add_argument("--trigger", default="", help="app (Ask AI), test, eval, api (default: any)")
    ap.add_argument("-n", type=int, default=3, help="how many runs (default 3)")
    a = ap.parse_args()
    key = api_key(pathlib.Path(a.env))
    if not key:
        print(f"No PLATFORM_API_KEYS in {a.env}")
        return 2
    base = f"/api/t/{a.tenant}"
    runs = get(a.url, key, f"{base}/workflow-runs", {"workflow_id": a.workflow, "trigger": a.trigger, "limit": a.n}).get("items") or []
    if not runs:
        print(f"No workflow runs in tenant {a.tenant}" + (f" with trigger {a.trigger}" if a.trigger else "") + (f" for {a.workflow}" if a.workflow else ""))
        return 1
    for r in runs:
        r = get(a.url, key, f"{base}/workflow-runs/{r['id']}")
        total = secs(r.get("created_at"), r.get("finished_at"))
        print(f"\n{r['created_at'][:19]} · {r['workflow_id']} {r['version']} · {r['trigger']} · {r['status']}"
              f" · {f'{total:.1f} s' if total is not None else 'not finished'}")
        print(f"  {r['input'][:90]!r}")
        queued = secs(r.get("created_at"), r.get("started_at"))
        if queued and queued > 1:
            print(f"  {'(waiting to start)':34} {queued:7.1f} s")
        for s in r.get("steps") or []:
            if s["status"] in ("pending", "skipped") and not s.get("started_at"):
                continue
            d = secs(s.get("started_at"), s.get("finished_at"))
            att = f" · {s['attempts']} attempts" if (s.get("attempts") or 0) > 1 else ""
            print(f"  {s['kind'][:8]:8} {s['label'][:25]:25} {(f'{d:7.1f} s' if d is not None else '      -  ')} {s['status']}{att}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
