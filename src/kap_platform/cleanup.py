"""Tenant clean-up: list everything a tenant has in KAP and in the platform, mark what to keep, delete the rest.

    python -m kap_platform cleanup --tenant <tid>                      # list only
    python -m kap_platform cleanup --tenant <tid> --keep sandbox_x     # also keep this name
    python -m kap_platform cleanup --tenant <tid> --delete <N>          # delete, N = the number the list printed

Kept: names starting with a keep prefix (default `sandbox_`), names given with --keep, and anything a kept
item uses (an agent's collections; a collection's data sources, pipeline and entity type; a test set's
automatic runs). MCP servers and entity types are listed but never deleted. Deletion runs in dependency
order (workflows and evaluations first, data sources last); an item that fails is reported and skipped.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable

# deletion order: what uses something goes before what it uses
ORDER = ("workflow", "eval_schedule", "eval_set", "search_index", "pg_dataset", "pg_source", "agent", "collection", "pipeline", "connector")
UNTOUCHED = ("mcp_server", "entity_type")
LABEL = {
    "workflow": "Workflow", "eval_schedule": "Automatic evaluation", "eval_set": "Test set", "search_index": "Search index",
    "pg_dataset": "PostgreSQL dataset", "pg_source": "PostgreSQL source", "agent": "Agent", "collection": "Collection",
    "pipeline": "Pipeline", "connector": "Data source", "mcp_server": "MCP server", "entity_type": "Entity type",
}
KAP_PATH = {"agent": "agents", "collection": "collections", "pipeline": "pipelines", "connector": "connectors"}


@dataclass
class Item:
    kind: str
    id: str
    name: str
    # what this item uses, as (kind, name)
    uses: list[tuple[str, str]] = field(default_factory=list)
    keep: bool = False
    reason: str = ""


def plan(items: list[Item], keep_prefixes: Iterable[str] = ("sandbox_",), keep_names: Iterable[str] = ()) -> list[Item]:
    """Mark each item keep or delete, with the reason. Kept items keep what they use."""
    prefixes = tuple(p for p in keep_prefixes if p)
    names = {n.strip() for n in keep_names if n.strip()}
    by = {(i.kind, i.name): i for i in items}
    for i in items:
        if i.kind in UNTOUCHED:
            i.keep, i.reason = True, "never deleted by this command"
        elif i.name in names:
            i.keep, i.reason = True, "listed with --keep"
        elif prefixes and i.name.startswith(prefixes):
            i.keep, i.reason = True, f"name starts with {next(p for p in prefixes if i.name.startswith(p))}"
    # what a kept item uses is kept too (repeated until nothing changes)
    changed = True
    while changed:
        changed = False
        for i in items:
            if not i.keep:
                continue
            for dep in i.uses:
                d = by.get(dep)
                if d and not d.keep:
                    d.keep, d.reason, changed = True, f"used by {LABEL[i.kind].lower()} {i.name}", True
    for i in items:
        if not i.keep and not i.reason:
            i.reason = "created in testing"
    return items


def report(items: list[Item]) -> str:
    """The plan as text, kind by kind, deletions first."""
    lines: list[str] = []
    for kind in (*ORDER, *UNTOUCHED):
        group = sorted((i for i in items if i.kind == kind), key=lambda i: (i.keep, i.name.lower()))
        if not group:
            continue
        lines.append(f"\n{LABEL[kind]}{'es' if LABEL[kind].endswith('x') else 's'} ({len(group)})")
        for i in group:
            lines.append(f"  {'KEEP  ' if i.keep else 'DELETE'}  {i.name}  · {i.reason}")
    n = sum(1 for i in items if not i.keep)
    lines.append(f"\n{n} to delete, {len(items) - n} to keep.")
    return "\n".join(lines)


def to_delete(items: list[Item]) -> list[Item]:
    rank = {k: n for n, k in enumerate(ORDER)}
    return sorted((i for i in items if not i.keep and i.kind in rank), key=lambda i: rank[i.kind])


# ---------------------------------------------------------------- reading and deleting
async def inventory(kap: Any, pool: Any, tid: str) -> list[Item]:
    from .evals.store import EvalStore
    from .pgsource.store import PgStore
    from .search.store import SearchStore
    from .workflows.store import WfStore

    items: list[Item] = []

    async def kap_all(path: str) -> list[dict[str, Any]]:
        return [x async for x in kap.paginate(tid, f"/api/{path}")]

    for a in await kap_all("agents"):
        items.append(Item("agent", str(a["id"]), a["name"], [("collection", c) for c in a.get("collections") or []]))
    for c in await kap_all("collections"):
        uses = [("connector", n) for n in c.get("connectors") or []]
        if c.get("pipeline_ref"):
            uses.append(("pipeline", c["pipeline_ref"]))
        et = (c.get("entity") or {}).get("entity_type_ref")
        if et:
            uses.append(("entity_type", et))
        items.append(Item("collection", str(c["id"]), c["name"], uses))
    for p in await kap_all("pipelines"):
        items.append(Item("pipeline", str(p["id"]), p["name"]))
    for k in await kap_all("connectors"):
        items.append(Item("connector", str(k["id"]), k["name"]))
    for kind, path in (("mcp_server", "mcp-servers"), ("entity_type", "entity-types")):
        try:
            items += [Item(kind, str(x.get("id", x.get("name"))), x.get("name", str(x.get("id")))) for x in await kap_all(path)]
        except Exception:  # listed only; a tenant without access to them is fine
            pass

    wf, ev, se, pg = WfStore(pool), EvalStore(pool), SearchStore(pool), PgStore(pool)
    for w in await wf.list_workflows(tid):
        doc = w.get("doc") or {}
        items.append(Item("workflow", w["id"], (doc.get("n") or doc.get("name") or w["id"]) if isinstance(doc, dict) else w["id"]))
    sets = await ev.list_sets(tid)
    set_name = {str(s["id"]): s["name"] for s in sets}
    for s in sets:
        items.append(Item("eval_set", str(s["id"]), s["name"]))
    for sc in await ev.list_schedules(tid):
        sname = set_name.get(str(sc["set_id"]), str(sc["set_id"]))
        it = Item("eval_schedule", str(sc["id"]), f"{sname} · automatic run")
        items.append(it)
        # a kept test set keeps its automatic runs
        for s in items:
            if s.kind == "eval_set" and s.name == sname:
                s.uses.append(("eval_schedule", it.name))
    for x in await se.list_indexes(tid):
        items.append(Item("search_index", str(x["id"]), x["name"]))
    sources, _ = await pg.list_sources(tid, 200, 0)
    src_name = {str(s["id"]): s["name"] for s in sources}
    for s in sources:
        items.append(Item("pg_source", str(s["id"]), s["name"]))
    datasets, _ = await pg.list_datasets(tid, None, 200, 0)
    for d in datasets:
        items.append(Item("pg_dataset", str(d["id"]), d["name"], [("pg_source", src_name.get(str(d.get("source_id")), ""))]))
    return items


async def delete(kap: Any, pool: Any, tid: str, items: list[Item], echo: Any = print) -> tuple[int, int]:
    """Delete in dependency order. Returns (deleted, failed)."""
    from .evals.store import EvalStore
    from .pgsource.store import PgStore
    from .search.store import SearchStore
    from .workflows.store import WfStore

    wf, ev, se, pg = WfStore(pool), EvalStore(pool), SearchStore(pool), PgStore(pool)
    ok = bad = 0
    for i in to_delete(items):
        try:
            if i.kind in KAP_PATH:
                await kap.request(tid, "DELETE", f"/api/{KAP_PATH[i.kind]}/{i.id}")
            elif i.kind == "workflow":
                await wf.delete_workflow(tid, i.id)
            elif i.kind == "eval_schedule":
                await ev.delete_schedule(tid, i.id)
            elif i.kind == "eval_set":
                await ev.delete_set(tid, i.id)
            elif i.kind == "search_index":
                await se.delete_index(tid, i.id)
            elif i.kind == "pg_dataset":
                await pg.delete_dataset(tid, i.id)
            elif i.kind == "pg_source":
                await pg.delete_source(tid, i.id)
            ok += 1
            echo(f"  deleted  {LABEL[i.kind]} {i.name}")
        except Exception as exc:  # report and go on: the rest may still be deletable
            bad += 1
            echo(f"  FAILED   {LABEL[i.kind]} {i.name}: {exc}")
    return ok, bad


async def run(settings: Any, tid: str, keep_prefixes: list[str], keep_names: list[str], confirm: int | None) -> int:
    from .db import create_pool
    from .kap.client import KapClient

    kap = KapClient(settings.kap_base_url, settings.tenants(), settings.kap_timeout_s)
    pool = await create_pool(settings.database_url, max_size=3)
    try:
        items = plan(await inventory(kap, pool, tid), keep_prefixes, keep_names)
        print(report(items))
        n = len(to_delete(items))
        if confirm is None:
            print(f"\nNothing deleted. To delete these {n} items run again with --delete {n}.")
            return 0
        if confirm != n:
            print(f"\nNothing deleted: --delete {confirm} does not match the {n} items to delete. Check the list and run again.")
            return 2
        print(f"\nDeleting {n} items…")
        ok, bad = await delete(kap, pool, tid, items)
        print(f"\nDone: {ok} deleted, {bad} failed.")
        return 1 if bad else 0
    finally:
        await kap.aclose()
        await pool.close()
