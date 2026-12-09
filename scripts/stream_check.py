#!/usr/bin/env python3
"""Does the composer's answer stream? Starts a workflow run, follows GET …/workflow-runs/{id}/events and
reports when the first words arrived, how many pieces came, whether a draft was replaced, and that the
streamed text is the answer the finished run gives (standard library only).

    python3 scripts/stream_check.py                                  # "What is GDP?" through askai_workflow in SCEAI
    python3 scripts/stream_check.py "What is the latest inflation rate?"
    python3 scripts/stream_check.py --show                           # print every event as it arrives
    python3 scripts/stream_check.py --workflow askai_combined --version v3

Exit code 0 when words streamed and matched the answer, 1 when the run ended without streaming or the texts
differ, 2 when the run failed or the API could not be reached. Reads the platform API key from .env
(PLATFORM_API_KEYS) like run_timings.py.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from run_timings import HERE, SCEAI, api_key, get  # noqa: E402

QUESTION = "What is GDP?"


def post(base: str, key: str, path: str, body: dict) -> dict:
    req = urllib.request.Request(base.rstrip("/") + path, data=json.dumps(body).encode(), method="POST",
                                 headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())


def events(base: str, key: str, path: str, timeout_s: float):
    """(event, data) pairs of a Server-Sent Events response, until `end` or the timeout."""
    req = urllib.request.Request(base.rstrip("/") + path, headers={"Authorization": f"Bearer {key}", "Accept": "text/event-stream"})
    deadline = time.time() + timeout_s
    with urllib.request.urlopen(req, timeout=timeout_s) as r:
        event, data = "", []
        while time.time() < deadline:
            raw = r.readline()
            if not raw:
                return
            line = raw.decode("utf-8", "replace").rstrip("\r\n")
            if not line:  # a blank line ends a frame
                if event:
                    try:
                        yield event, json.loads("\n".join(data) or "null")
                    except ValueError:
                        yield event, "\n".join(data)
                    if event == "end":
                        return
                event, data = "", []
            elif line.startswith("event:"):
                event = line[6:].strip()
            elif line.startswith("data:"):
                data.append(line[5:].lstrip())
            # a line starting with ":" is a keep-alive comment


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("question", nargs="?", default=QUESTION)
    ap.add_argument("--url", default="http://127.0.0.1:8180")
    ap.add_argument("--env", default=str(HERE / ".env"))
    ap.add_argument("--tenant", default=SCEAI)
    ap.add_argument("--workflow", default="askai_workflow")
    ap.add_argument("--version", default="", help="a workflow version (default: the newest)")
    ap.add_argument("--timeout", type=float, default=300, help="seconds to follow the run (default 300)")
    ap.add_argument("--show", action="store_true", help="print every event as it arrives")
    a = ap.parse_args()
    key = api_key(pathlib.Path(a.env))
    if not key:
        print(f"No PLATFORM_API_KEYS in {a.env}")
        return 2
    base = f"/api/t/{a.tenant}"
    try:
        run = post(a.url, key, f"{base}/workflow-runs", {"workflow_id": a.workflow, "input": a.question, "trigger": "test",
                                                          "created_by": "stream_check", **({"version": a.version} if a.version else {})})
    except urllib.error.URLError as e:
        print(f"Could not start the run: {e}")
        return 2
    rid = run["id"]
    print(f"run {rid} · {a.workflow} {run.get('version') or ''} · {a.question!r}")
    t0 = time.time()
    first = None
    pieces, replaced, status = [], 0, ""
    steps: dict[str, str] = {}
    try:
        for ev, data in events(a.url, key, f"{base}/workflow-runs/{rid}/events", a.timeout):
            at = time.time() - t0
            if a.show:
                print(f"  {at:6.1f} s  {ev:8} {json.dumps(data, ensure_ascii=False)[:160]}")
            if ev == "step" and isinstance(data, dict):
                label, st = str(data.get("label") or data.get("node") or "?"), str(data.get("status") or "")
                if steps.get(label) != st:
                    steps[label] = st
                    if not a.show:
                        print(f"  {at:6.1f} s  {label[:28]:28} {st}")
            elif ev == "delta" and isinstance(data, dict):
                if first is None:
                    first = at
                    print(f"  {at:6.1f} s  first words from {data.get('label') or data.get('step')}")
                pieces.append(str(data.get("text") or ""))
            elif ev == "replace":
                replaced += 1
                pieces.clear()
                print(f"  {at:6.1f} s  draft replaced ({(data or {}).get('reason') if isinstance(data, dict) else ''})")
            elif ev == "end" and isinstance(data, dict):
                status = str(data.get("status") or "")
    except urllib.error.URLError as e:
        print(f"Could not follow the run: {e}")
        return 2
    total = time.time() - t0
    time.sleep(1)
    final = get(a.url, key, f"{base}/workflow-runs/{rid}")
    status = status or str(final.get("status") or "")
    answer = (final.get("answer") or "").strip()
    streamed = "".join(pieces).strip()
    print(f"\n{status} after {total:.1f} s · {len(pieces)} pieces · {replaced} replaced · first words at "
          f"{f'{first:.1f} s' if first is not None else 'never'}")
    print("answer:   " + answer.replace("\n", " ")[:300])
    if status != "succeeded":
        print(f"the run did not succeed: {final.get('error') or ''}")
        return 2
    if not pieces:
        print("no words were streamed: is the composer's step set to stream (np.stream = 1), and is the run on the newest version?")
        return 1
    if " ".join(streamed.split()) != " ".join(answer.split()):
        print("the streamed text differs from the answer (a fallback or a rewrite may have replaced it):")
        print("streamed: " + streamed.replace("\n", " ")[:300])
        return 1
    print("the streamed words are the answer")
    return 0


if __name__ == "__main__":
    sys.exit(main())
