"""Embeddings from an OpenAI-compatible server (POST /v1/embeddings).

Configured with PLATFORM_SEARCH_EMBED_URL (the server's origin, e.g. http://embed-server:8000) and
optionally PLATFORM_SEARCH_EMBED_MODEL (default: the first model the server lists). Without a URL,
indexes are built and searched by keywords only. Vectors are normalised float32.
"""
from __future__ import annotations

from typing import Any, Sequence

import httpx
import numpy as np

from ..config import Settings
from .rank import normalise

BATCH = 32


class EmbedError(Exception):
    pass


class Embedder:
    def __init__(self, settings: Settings, transport: httpx.AsyncBaseTransport | None = None):
        self.url = settings.search_embed_url.rstrip("/")
        self.model = settings.search_embed_model
        self.chars = settings.search_embed_chars
        headers = {"Authorization": f"Bearer {settings.search_embed_api_key}"} if settings.search_embed_api_key else {}
        self._http = httpx.AsyncClient(base_url=self.url or "http://unset", timeout=120.0, transport=transport, headers=headers)

    @property
    def enabled(self) -> bool:
        return bool(self.url)

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _model(self) -> str:
        if not self.model:
            r = await self._http.get("/v1/models")
            if r.status_code >= 400:
                raise EmbedError(f"embedding server answered {r.status_code} to /v1/models")
            items = r.json().get("data") or []
            if not items:
                raise EmbedError("the embedding server lists no models")
            self.model = items[0]["id"]
        return self.model

    async def embed(self, texts: Sequence[str]) -> list[np.ndarray]:
        """One normalised vector per text (texts are cut to `search_embed_chars`)."""
        out: list[np.ndarray] = []
        model = await self._model()
        for i in range(0, len(texts), BATCH):
            batch = [t[: self.chars] or " " for t in texts[i : i + BATCH]]
            try:
                r = await self._http.post("/v1/embeddings", json={"model": model, "input": batch})
            except httpx.HTTPError as exc:
                raise EmbedError(f"embedding server not reachable: {exc}") from exc
            if r.status_code >= 400:
                raise EmbedError(f"embedding server answered {r.status_code}: {r.text[:200]}")
            data: list[dict[str, Any]] = sorted(r.json().get("data") or [], key=lambda d: d.get("index", 0))
            if len(data) != len(batch):
                raise EmbedError("the embedding server returned a different number of vectors")
            out += [normalise(d["embedding"]) for d in data]
        return out
