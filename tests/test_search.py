"""Search indexes: ranking, definitions, building, searching, and the MCP endpoint KAP calls."""
import asyncio
import json
from datetime import datetime, timedelta, timezone

import pytest
from cryptography.fernet import Fernet
from fastapi.testclient import TestClient

from kap_platform.api.app import create_api
from kap_platform.config import Settings
from kap_platform.pgsource import export
from kap_platform.search import engine, rank, runner, spec

from pg_fakes import SBX, FakeKap, FakeQueuePool, FakeS3, FakeSession, MemoryStore, opener_for
from search_fakes import FakeEmbedder, MemorySearchStore

AUTH = {"Authorization": "Bearer k1"}
MCP = {"Authorization": "Bearer mcp-secret"}
BASE = f"/api/t/{SBX}"
SOURCE = {"name": "rimal", "host": "db", "port": 5432, "database": "rimal_health", "username": "rimal_ro", "password": "pw", "sslmode": "disable"}
COLUMNS = [
    {"name": "facility_id", "type": "text", "nullable": False}, {"name": "name_en", "type": "text", "nullable": False},
    {"name": "governorate", "type": "text", "nullable": False}, {"name": "beds", "type": "integer", "nullable": True},
    {"name": "highlights", "type": "text", "nullable": False}, {"name": "opened_on", "type": "date", "nullable": True},
    {"name": "is_operational", "type": "boolean", "nullable": False}, {"name": "photo", "type": "bytea", "nullable": True},
]
ROWS = [
    ("RH-01", "Rimal General Hospital", "Capital Governorate", 620, "A new cardiac unit with 40 beds opened in January 2026."),
    ("RH-02", "Northern Regional Hospital", "Northern Governorate", 240, "The emergency department is being expanded to 40 bays."),
    ("RH-04", "Southern District Hospital", "Southern Governorate", 110, "A telehealth hub links specialists to 9 primary health centres in remote villages."),
    ("PHC-27", "Wadi Sareer Mobile Clinic", "Southern Governorate", None, "Visits 6 villages twice a week."),
]
DEF = {
    "name": "rimal_facilities", "description": "Hospitals and clinics of the Rimal Ministry of Health.", "table": "public.facilities", "key": "facility_id",
    "fields": [
        {"name": "name_en", "label": "Name", "searchable": True, "filterable": False, "retrievable": True},
        {"name": "governorate", "label": "Governorate", "searchable": False, "filterable": True, "retrievable": True},
        {"name": "beds", "label": "Beds", "searchable": False, "filterable": True, "retrievable": True},
        {"name": "highlights", "label": "Highlights", "searchable": True, "filterable": False, "retrievable": True},
    ],
    "filters": [{"column": "is_operational", "op": "is_true"}],
}


# ---------------------------------------------------------------- ranking and filters
def test_tokens_and_bm25():
    assert rank.tokens("Hospitals, CENTRES and facilities") == ["hospital", "centre", "facility"]
    assert rank.tokens("مستشفى الرمال العام") == rank.tokens("مُستشفى الرمال العام")  # diacritics ignored
    assert rank.tokens("الأطفال ٢٠٢٦") == ["الاطفال", "2026"]
    b = rank.Bm25(["cardiac unit opened", "telehealth hub for villages", "cardiac cardiac surgery"])
    s = b.scores("cardiac")
    assert set(s) == {0, 2} and s[2] > s[0]
    assert b.scores("nothing matches") == {}
    assert rank.rrf([[1, 2, 3], [3, 1]])[0][0] == 1


def test_filters():
    kinds = {"governorate": "text", "beds": "number", "opened_on": "date", "is_public": "bool"}
    f = rank.check_filters([{"field": "beds", "op": ">", "value": 100}, {"field": "governorate", "op": "=", "value": "southern governorate"}], kinds)
    assert rank.matches({"beds": 110, "governorate": "Southern Governorate"}, f)
    assert not rank.matches({"beds": 90, "governorate": "Southern Governorate"}, f)
    assert not rank.matches({"beds": None, "governorate": "Southern Governorate"}, f)
    assert rank.check_filters({"governorate": "Capital Governorate"}, kinds)[0]["op"] == "="  # dict shorthand
    f2 = rank.check_filters([{"field": "opened_on", "op": "between", "value": ["2020-01-01", "2024-12-31"]}], kinds)
    assert rank.matches({"opened_on": "2023-05-01"}, f2) and not rank.matches({"opened_on": "2025-01-01"}, f2)
    assert rank.matches({"governorate": "Capital"}, rank.check_filters([{"field": "governorate", "op": "in", "value": ["capital", "coastal"]}], kinds))
    for bad, msg in [
        ([{"field": "name", "op": "=", "value": "x"}], "unknown filter field 'name'"),
        ([{"field": "beds", "op": "~", "value": 1}], "unknown operator"),
        ([{"field": "beds", "op": ">", "value": "many"}], "is a number"),
        ([{"field": "governorate", "op": ">", "value": "a"}], "works on numbers and dates"),
        ([{"field": "beds", "op": "between", "value": [1]}], "between needs a list"),
        ("governorate=x", "must be a list"),
    ]:
        with pytest.raises(rank.FilterError, match=msg):
            rank.check_filters(bad, kinds)


# ---------------------------------------------------------------- definitions
def test_definition_checks():
    s, p = spec.normalize(DEF)
    assert p == [] and s["fields"][0] == {"name": "name_en", "label": "Name", "searchable": True, "filterable": False, "retrievable": True}
    _, p = spec.normalize({**DEF, "name": "Bad Name", "fields": [{"name": "beds", "searchable": False, "filterable": True}]})
    assert any(x.startswith("name:") for x in p) and any("searchable" in x for x in p)
    s2, p = spec.check({**s, "fields": s["fields"] + [{"name": "beds", "label": "B", "searchable": True, "filterable": False, "retrievable": True}]}, COLUMNS)
    assert any("listed" not in x and "only text columns can be searchable" in x for x in p)
    s3, p = spec.check(s, COLUMNS)
    assert p == [] and [f["kind"] for f in s3["fields"]] == ["text", "text", "number", "text"]
    sql, args = spec.read_sql(s3)
    assert sql == 'select "facility_id"::text as __key, "name_en", "governorate", "beds", "highlights"\n  from "public"."facilities"\n where "is_operational" is true\n order by 1' and args == []
    assert [f["name"] for f in spec.suggest(COLUMNS)] == ["facility_id", "name_en", "governorate", "beds", "highlights", "opened_on", "is_operational"]  # bytea left out


# ---------------------------------------------------------------- API, build, search, MCP
@pytest.fixture
def env(monkeypatch):
    db, sdb = {}, {}
    session = FakeSession(queries={})
    session.columns_by_table["public.facilities"] = COLUMNS
    monkeypatch.setattr(export, "SERVICES", export.Services(store_factory=lambda pool: MemoryStore(db), s3_factory=lambda st: FakeS3(), opener=opener_for(session)))
    emb = FakeEmbedder()
    monkeypatch.setattr(runner, "SERVICES", runner.Services(store_factory=lambda pool: MemorySearchStore(sdb, db.get("sources")), embedder_factory=lambda s: emb))
    engine.CACHE._by_index.clear()
    pool = FakeQueuePool()
    kap = Kap()
    settings = Settings(api_keys=["k1"], tenants_file="none.yaml", secret_key=Fernet.generate_key().decode(), mcp_token="mcp-secret", public_base_url="http://platform-api:8080")

    async def pool_factory():
        return pool

    with TestClient(create_api(settings, pool_factory=pool_factory, kap_factory=lambda: kap)) as c:
        sid = c.post(f"{BASE}/pg-sources", json=SOURCE, headers=AUTH).json()["id"]
        yield {"c": c, "db": db, "sdb": sdb, "pool": pool, "session": session, "emb": emb, "settings": settings, "sid": sid, "kap": kap}


class Kap(FakeKap):
    def __init__(self):
        super().__init__()
        self.objects["mcp-servers"] = []

    async def request(self, tenant_id, method, path, *, params=None, json=None):
        parts = path.strip("/").split("/")
        if parts[1] == "mcp-servers":
            self.calls.append((method, path, json))
            if method == "POST" and len(parts) == 2:
                srv = {"id": "srv-1", "is_active": True, **json}
                self.objects["mcp-servers"].append(srv)
                return srv
            if method == "PATCH":
                srv = next(s for s in self.objects["mcp-servers"] if s["id"] == parts[2])
                srv.update(json)
                return srv
            if method == "POST" and parts[-1] == "check":
                return {"status": "ok", "checked_at": "2026-11-29T10:00:00Z", "reason_code": None, "missing_tools": None}
        return await super().request(tenant_id, method, path, params=params, json=json)


def set_rows(env, rows):
    s, _ = spec.normalize(DEF)
    s, _ = spec.check(s, COLUMNS)
    sql, _ = spec.read_sql(s)
    key = f"{sql}\n limit {env['settings'].search_max_rows + 1}".strip()
    env["session"].queries[key] = (["__key", "name_en", "governorate", "beds", "highlights"], [r for r in rows])


def build(env, run_id):
    return asyncio.run(runner.build(env["pool"], env["settings"], run_id))


def create(env):
    set_rows(env, ROWS)
    r = env["c"].post(f"{BASE}/search-indexes", json={**DEF, "source_id": env["sid"]}, headers=AUTH)
    assert r.status_code == 201, r.text
    idx = r.json()
    run = env["c"].get(f"{BASE}/search-runs", params={"index_id": idx["id"]}, headers=AUTH).json()["items"][0]
    assert env["pool"].enqueued[-1]["kind"] == "search_build"
    return idx, run


def mcp(env, method, params=None, id_=1, headers=MCP):
    return env["c"].post(f"/mcp/t/{SBX}", json={"jsonrpc": "2.0", "id": id_, "method": method, "params": params or {}}, headers=headers)


def test_create_build_and_search(env):
    c = env["c"]
    idx, run = create(env)
    assert idx["status"] == "new" and [f["kind"] for f in idx["fields"]] == ["text", "text", "number", "text"]
    out = build(env, run["id"])
    assert out == {"status": "succeeded", "read": 4, "new": 4, "changed": 0, "removed": 0, "unchanged": 0, "embedded": 4}
    idx = c.get(f"{BASE}/search-indexes/{idx['id']}", headers=AUTH).json()
    assert (idx["status"], idx["version"], idx["doc_count"], idx["embedded_count"]) == ("ready", 1, 4, 4)
    assert idx["last_run"]["status"] == "succeeded"

    # keyword search
    r = c.post(f"{BASE}/search-indexes/{idx['id']}/search", json={"query": "cardiac unit"}, headers=AUTH).json()
    assert r["results"][0]["key"] == "RH-01" and "keywords" in r["results"][0]["matched"] and r["meaning_search"] is True
    assert r["results"][0]["fields"] == {"name_en": "Rimal General Hospital", "governorate": "Capital Governorate", "beds": 620, "highlights": ROWS[0][4]}
    # meaning: no shared word with "distant rural care" except through synonyms → the telehealth hospital and the mobile clinic
    r = c.post(f"{BASE}/search-indexes/{idx['id']}/search", json={"query": "distant rural care", "top": 2}, headers=AUTH).json()
    assert {x["key"] for x in r["results"]} == {"RH-04", "PHC-27"} and all("meaning" in x["matched"] for x in r["results"])
    # filters only, and filters with a query
    r = c.post(f"{BASE}/search-indexes/{idx['id']}/search", json={"filters": [{"field": "governorate", "op": "=", "value": "Southern Governorate"}]}, headers=AUTH).json()
    assert [x["key"] for x in r["results"]] == ["PHC-27", "RH-04"] and r["matches"] == 2
    r = c.post(f"{BASE}/search-indexes/{idx['id']}/search", json={"filters": [{"field": "beds", "op": ">=", "value": 240}]}, headers=AUTH).json()
    assert [x["key"] for x in r["results"]] == ["RH-01", "RH-02"]
    r = c.post(f"{BASE}/search-indexes/{idx['id']}/search", json={"query": "hospital", "filters": {"governorate": "Northern Governorate"}}, headers=AUTH).json()
    assert [x["key"] for x in r["results"]] == ["RH-02"]
    bad = c.post(f"{BASE}/search-indexes/{idx['id']}/search", json={"filters": [{"field": "highlights", "op": "=", "value": "x"}]}, headers=AUTH)
    assert bad.status_code == 422 and "unknown filter field 'highlights'" in bad.json()["message"]


def test_refresh_counts_and_versions(env):
    c = env["c"]
    idx, run = create(env)
    build(env, run["id"])
    r = c.post(f"{BASE}/search-indexes/{idx['id']}/build", headers=AUTH)
    assert r.status_code == 201
    assert c.post(f"{BASE}/search-indexes/{idx['id']}/build", headers=AUTH).status_code == 409  # one at a time
    assert build(env, r.json()["id"]) == {"status": "succeeded", "read": 4, "new": 0, "changed": 0, "removed": 0, "unchanged": 4, "embedded": 0}
    assert c.get(f"{BASE}/search-indexes/{idx['id']}", headers=AUTH).json()["version"] == 1  # nothing changed

    rows = [(*ROWS[0][:3], 640, ROWS[0][4]), ROWS[1], ROWS[2]]  # RH-01 beds changed, PHC-27 gone
    set_rows(env, rows)
    rid = c.post(f"{BASE}/search-indexes/{idx['id']}/build", headers=AUTH).json()["id"]
    assert build(env, rid) == {"status": "succeeded", "read": 3, "new": 0, "changed": 1, "removed": 1, "unchanged": 2, "embedded": 1}
    idx2 = c.get(f"{BASE}/search-indexes/{idx['id']}", headers=AUTH).json()
    assert (idx2["version"], idx2["doc_count"]) == (2, 3)
    r = c.post(f"{BASE}/search-indexes/{idx['id']}/search", json={"query": "cardiac"}, headers=AUTH).json()
    assert r["results"][0]["fields"]["beds"] == 640  # the cache follows the version


def test_without_embeddings_and_failures(env):
    env["emb"].enabled = False
    idx, run = create(env)
    assert build(env, run["id"])["embedded"] == 0
    i = env["c"].get(f"{BASE}/search-indexes/{idx['id']}", headers=AUTH).json()
    assert (i["status"], i["embedded_count"]) == ("ready", 0)
    r = env["c"].post(f"{BASE}/search-indexes/{idx['id']}/search", json={"query": "distant rural care"}, headers=AUTH).json()
    assert r["results"] == [] and r["meaning_search"] is False  # keywords only

    # embedding server down: built anyway, with a note; the next build embeds what is missing
    env["emb"].enabled, env["emb"].fail = True, True
    rid = env["c"].post(f"{BASE}/search-indexes/{idx['id']}/build", headers=AUTH).json()["id"]
    out = build(env, rid)
    assert out["status"] == "succeeded" and out["embedded"] == 0
    assert "meaning search unavailable" in env["c"].get(f"{BASE}/search-runs/{rid}", headers=AUTH).json()["error"]
    env["emb"].fail = False
    rid = env["c"].post(f"{BASE}/search-indexes/{idx['id']}/build", headers=AUTH).json()["id"]
    assert build(env, rid)["embedded"] == 4
    assert env["c"].get(f"{BASE}/search-indexes/{idx['id']}", headers=AUTH).json()["embedded_count"] == 4

    # the table lost a column: the build fails and says why; the index keeps serving its last version
    env["session"].columns_by_table["public.facilities"] = [c for c in COLUMNS if c["name"] != "beds"]
    rid = env["c"].post(f"{BASE}/search-indexes/{idx['id']}/build", headers=AUTH).json()["id"]
    out = build(env, rid)
    assert out["status"] == "failed" and 'column "beds" does not exist' in out["error"]
    assert env["c"].get(f"{BASE}/search-indexes/{idx['id']}", headers=AUTH).json()["status"] == "ready"


def test_validation_and_crud(env):
    c = env["c"]
    r = c.post(f"{BASE}/search-indexes", json={**DEF, "source_id": env["sid"], "key": "nope"}, headers=AUTH)
    assert r.status_code == 422 and 'key: column "nope" does not exist' in r.json()["message"]
    assert c.post(f"{BASE}/search-indexes", json={**DEF, "source_id": env["sid"], "name": "X"}, headers=AUTH).status_code == 422
    idx, _ = create(env)
    assert c.post(f"{BASE}/search-indexes", json={**DEF, "source_id": env["sid"]}, headers=AUTH).status_code == 409
    r = c.patch(f"{BASE}/search-indexes/{idx['id']}", json={"description": "Changed", "schedule_minutes": 60}, headers=AUTH).json()
    assert r["description"] == "Changed" and r["schedule_minutes"] == 60 and r["next_run_at"]
    assert c.get(f"{BASE}/search-indexes", headers=AUTH).json()["total"] == 1
    assert c.delete(f"{BASE}/search-indexes/{idx['id']}", headers=AUTH).status_code == 204
    assert c.get(f"{BASE}/search-indexes/{idx['id']}", headers=AUTH).status_code == 404


def test_schedule_tick(env):
    idx, run = create(env)
    build(env, run["id"])
    env["c"].patch(f"{BASE}/search-indexes/{idx['id']}", json={"schedule_minutes": 60}, headers=AUTH)
    later = datetime.now(timezone.utc) + timedelta(hours=2)
    started = asyncio.run(runner.schedule_tick(env["pool"], env["settings"], later))
    assert len(started) == 1 and env["sdb"]["runs"][started[0]]["trigger"] == "schedule"
    assert asyncio.run(runner.schedule_tick(env["pool"], env["settings"], later)) == []  # next run moved on


def test_mcp_endpoint(env):
    idx, run = create(env)
    build(env, run["id"])
    assert mcp(env, "initialize", headers={}).status_code == 401
    assert mcp(env, "initialize", headers={"Authorization": "Bearer wrong"}).status_code == 401
    r = mcp(env, "initialize", {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "kap"}})
    assert r.status_code == 200 and r.headers["mcp-session-id"]
    assert r.json()["result"]["protocolVersion"] == "2025-03-26" and r.json()["result"]["capabilities"] == {"tools": {"listChanged": False}}
    note = env["c"].post(f"/mcp/t/{SBX}", json={"jsonrpc": "2.0", "method": "notifications/initialized"}, headers=MCP)
    assert note.status_code == 202
    tools = mcp(env, "tools/list").json()["result"]["tools"]
    assert [t["name"] for t in tools] == ["list_search_indexes", "search_index"] and tools[1]["inputSchema"]["required"] == ["index"]

    listed = mcp(env, "tools/call", {"name": "list_search_indexes", "arguments": {}}).json()["result"]
    d = listed["structuredContent"]["indexes"][0]
    assert d["index"] == "rimal_facilities" and d["rows"] == 4
    gov = next(f for f in d["fields"] if f["name"] == "governorate")
    assert gov["filterable"] and gov["values"] == ["Capital Governorate", "Northern Governorate", "Southern Governorate"]

    res = mcp(env, "tools/call", {"name": "search_index", "arguments": {"index": "rimal_facilities", "query": "telehealth hub", "top": 1}}).json()["result"]
    assert res["isError"] is False and res["structuredContent"]["results"][0]["key"] == "RH-04"
    assert json.loads(res["content"][0]["text"])["results"][0]["fields"]["beds"] == 110

    res = mcp(env, "tools/call", {"name": "search_index", "arguments": {"index": "nope"}}).json()["result"]
    assert res["isError"] and "Available indexes: rimal_facilities" in res["content"][0]["text"]
    res = mcp(env, "tools/call", {"name": "search_index", "arguments": {"index": "rimal_facilities", "filters": [{"field": "x", "op": "=", "value": 1}]}}).json()["result"]
    assert res["isError"] and res["content"][0]["text"].startswith("Filter not accepted: unknown filter field 'x'")
    assert mcp(env, "nope/method").json()["error"]["code"] == -32601
    assert mcp(env, "ping").json()["result"] == {}
    batch = env["c"].post(f"/mcp/t/{SBX}", json=[{"jsonrpc": "2.0", "id": 1, "method": "ping"}, {"jsonrpc": "2.0", "method": "notifications/x"}], headers=MCP).json()
    assert batch == [{"jsonrpc": "2.0", "id": 1, "result": {}}]
    assert env["c"].get(f"/mcp/t/{SBX}").status_code == 405
    assert env["c"].post("/mcp/t/00000000-0000-0000-0000-000000000000", json={"jsonrpc": "2.0", "id": 1, "method": "ping"}, headers=MCP).status_code == 404


def test_register_in_kap(env):
    c = env["c"]
    info = c.get(f"{BASE}/search-mcp", headers=AUTH).json()
    assert info["url"] == f"http://platform-api:8080/mcp/t/{SBX}" and info["tools"] == ["list_search_indexes", "search_index"] and info["token_set"] is True
    r = c.post(f"{BASE}/search-mcp/register", headers=AUTH)
    assert r.status_code == 200 and r.json()["check"]["status"] == "ok"
    method, path, body = env["kap"].calls[-2]
    assert (method, path) == ("POST", "/api/mcp-servers") and body["headers"] == {"Authorization": "Bearer mcp-secret"} and body["type"] == "streamable_http"
    # registering again updates the same server
    c.post(f"{BASE}/search-mcp/register", headers=AUTH)
    assert env["kap"].calls[-2][0] == "PATCH" and len(env["kap"].objects["mcp-servers"]) == 1


def test_embedder_against_a_server():
    import httpx
    from kap_platform.search.embed import EmbedError, Embedder

    seen = []

    def handler(req):
        seen.append(req.url.path)
        if req.url.path == "/v1/models":
            return httpx.Response(200, json={"data": [{"id": "bge-m3"}]})
        body = json.loads(req.content)
        assert body["model"] == "bge-m3" and all(len(t) <= 10 for t in body["input"])
        return httpx.Response(200, json={"data": [{"index": i, "embedding": [3.0, 4.0]} for i in range(len(body["input"]))]})

    s = Settings(tenants_file="none.yaml", search_embed_url="http://embed:8000/", search_embed_chars=10)
    e = Embedder(s, transport=httpx.MockTransport(handler))
    vecs = asyncio.run(e.embed(["a" * 50] * 40))
    assert len(vecs) == 40 and [round(float(x), 2) for x in vecs[0]] == [0.6, 0.8]
    assert seen == ["/v1/models", "/v1/embeddings", "/v1/embeddings"]  # batches of 32
    assert not Embedder(Settings(tenants_file="none.yaml")).enabled
    bad = Embedder(s, transport=httpx.MockTransport(lambda r: httpx.Response(503, text="down")))
    bad.model = "m"
    with pytest.raises(EmbedError, match="503"):
        asyncio.run(bad.embed(["x"]))
