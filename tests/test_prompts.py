"""Agent prompt versions: shared by every console user, since KAP never returns a prompt."""
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from kap_platform import prompts
from kap_platform.api.app import create_api
from kap_platform.config import Settings

from pg_fakes import SBX, FakeKap, FakeQueuePool

AUTH = {"Authorization": "Bearer k1"}
BASE = f"/api/t/{SBX}/prompt-versions"


class MemoryPromptStore:
    def __init__(self, db: dict):
        self.db = db

    async def list(self, tid, agent):
        return sorted(self.db.get((tid, prompts.key(agent)), []), key=lambda r: -r["n"])

    async def add(self, tid, agent, v):
        rows = self.db.setdefault((tid, prompts.key(agent)), [])
        last = max(rows, key=lambda r: r["n"], default=None)
        if last and last["text"] == v.text:
            return last, False
        r = {"n": (last["n"] if last else 0) + 1, "text": v.text, "blocks": v.blocks, "by_user": v.by.strip(), "note": v.note.strip(), "at": datetime.now(timezone.utc)}
        rows.append(r)
        return r, True

    async def rename(self, tid, agent, to):
        if prompts.key(agent) != prompts.key(to):
            self.db[(tid, prompts.key(to))] = self.db.pop((tid, prompts.key(agent)), [])


@pytest.fixture
def c(monkeypatch):
    db: dict = {}
    monkeypatch.setattr(prompts, "SERVICES", prompts.Services(store_factory=lambda pool: MemoryPromptStore(db)))
    pool = FakeQueuePool()

    async def pool_factory():
        return pool

    settings = Settings(api_keys=["k1"], tenants_file="none.yaml", public_base_url="http://platform-api:8080")
    with TestClient(create_api(settings, pool_factory=pool_factory, kap_factory=lambda: FakeKap())) as client:
        yield client


def test_versions_are_numbered_and_unchanged_text_is_not_a_new_version(c):
    assert c.get(f"{BASE}/askai_data_agent", headers=AUTH).json() == {"items": []}
    r = c.post(f"{BASE}/askai_data_agent", json={"text": "A", "by": "setup script", "note": "First version"}, headers=AUTH)
    assert r.status_code == 201 and r.json()["n"] == 1 and r.json()["by"] == "setup script"
    assert c.post(f"{BASE}/Askai_Data_Agent", json={"text": "A"}, headers=AUTH).status_code == 200  # same text, any case
    blocks = [{"id": "b1", "kind": "role", "text": "B"}]
    assert c.post(f"{BASE}/askai_data_agent", json={"text": "B", "blocks": blocks}, headers=AUTH).json()["n"] == 2
    items = c.get(f"{BASE}/askai_data_agent", headers=AUTH).json()["items"]
    assert [v["n"] for v in items] == [2, 1] and items[0]["blocks"] == blocks and items[1]["note"] == "First version"


def test_rename_moves_the_history(c):
    c.post(f"{BASE}/old_name", json={"text": "A"}, headers=AUTH)
    assert c.post(f"{BASE}/old_name/rename", json={"to": "new_name"}, headers=AUTH).status_code == 204
    assert [v["text"] for v in c.get(f"{BASE}/new_name", headers=AUTH).json()["items"]] == ["A"]
    assert c.get(f"{BASE}/old_name", headers=AUTH).json()["items"] == []


def test_refusals(c):
    assert c.get(f"{BASE}/x", headers={}).status_code == 401
    assert c.get("/api/t/00000000-0000-0000-0000-000000000000/prompt-versions/x", headers=AUTH).status_code == 404
    assert c.post(f"{BASE}/x", json={"text": ""}, headers=AUTH).status_code == 422
    assert c.get(f"{BASE}/bad%3Fname%3D1", headers=AUTH).status_code == 422
    assert c.get(f"{BASE}/%20leading", headers=AUTH).status_code == 422
    assert c.get(f"{BASE}/Composer%20Agent", headers=AUTH).status_code == 200  # the customer document's names have spaces
