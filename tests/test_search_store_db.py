"""SearchStore against a real Postgres (migration 0009). Skipped unless PLATFORM_TEST_DATABASE_URL is set."""
import os

import asyncpg
import pytest

from kap_platform.db import create_pool, migrate
from kap_platform.search.store import Conflict, SearchStore

BASE = os.environ.get("PLATFORM_TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not BASE, reason="PLATFORM_TEST_DATABASE_URL not set")
SCHEMA = "kap_platform_search_test"
TENANT = "71b6c98a-7f7a-4a8b-ab31-132c85bdc88b"


def dsn() -> str:
    sep = "&" if "?" in BASE else "?"
    return f"{BASE}{sep}search_path={SCHEMA}"


@pytest.fixture
async def pool():
    admin = await asyncpg.connect(BASE)
    await admin.execute(f"drop schema if exists {SCHEMA} cascade; create schema {SCHEMA}")
    await admin.close()
    await migrate(dsn())
    p = await create_pool(dsn(), max_size=4)
    yield p
    await p.close()
    admin = await asyncpg.connect(BASE)
    await admin.execute(f"drop schema if exists {SCHEMA} cascade")
    await admin.close()


async def test_indexes_docs_runs(pool):
    src = await pool.fetchval("insert into pg_source (tenant_id, name, host, database, username) values ($1, 's', 'h', 'd', 'u') returning id::text", TENANT)
    st = SearchStore(pool)
    fields = [{"name": "name_en", "label": "Name", "kind": "text", "searchable": True, "filterable": False, "retrievable": True}]
    iid = await st.create_index(TENANT, {"name": "facilities", "source_id": src, "table_name": "public.facilities", "key_column": "id", "fields": fields, "filters": []})
    with pytest.raises(Conflict):
        await st.create_index(TENANT, {"name": "facilities", "source_id": src, "table_name": "public.x", "key_column": "id", "fields": fields})
    i = await st.get_index(TENANT, iid)
    assert i["source_name"] == "s" and i["fields"] == fields and i["last_run"] is None
    await st.upsert_docs(iid, [{"doc_key": "a", "fields": {"name_en": "A"}, "text": "Name: A", "hash": "h1", "vector": b"\x00\x00\x80?"},
                               {"doc_key": "b", "fields": {"name_en": "B"}, "text": "Name: B", "hash": "h2"}])
    assert await st.doc_hashes(iid) == {"a": ("h1", True), "b": ("h2", False)}
    await st.upsert_docs(iid, [{"doc_key": "a", "fields": {"name_en": "A"}, "text": "Name: A", "hash": "h1"}])  # same content: the vector is kept
    await st.upsert_docs(iid, [{"doc_key": "b", "fields": {"name_en": "B2"}, "text": "Name: B2", "hash": "h3"}])
    assert await st.counts(iid) == (2, 1)
    await st.delete_docs(iid, ["b"])
    docs = await st.all_docs(iid)
    assert [d["doc_key"] for d in docs] == ["a"] and bytes(docs[0]["vector"]) == b"\x00\x00\x80?"
    rid = await st.create_run(TENANT, iid, "manual")
    assert await st.has_active_run(iid)
    await st.update_run(rid, {"status": "succeeded", "counts": {"new": 2}})
    assert (await st.get_run(TENANT, rid))["index_name"] == "facilities" and not await st.has_active_run(iid)
    assert (await st.get_index_by_name(TENANT, "facilities"))["last_run"]["status"] == "succeeded"
    await st.delete_index(TENANT, iid)
    assert await st.list_indexes(TENANT) == []
