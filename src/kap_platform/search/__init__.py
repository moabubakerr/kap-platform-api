"""Search indexes: a copy of a source table, indexed by the platform for keyword and meaning search,
and searched by KAP agents through the platform's MCP tools.

  spec.py    index definition: fields and their attributes, checks against the table, the read query
  rank.py    tokenising (English + Arabic), BM25, cosine, reciprocal rank fusion, filters (pure)
  embed.py   embeddings from an OpenAI-compatible server (optional: without it, keyword search only)
  engine.py  in-memory search over one index (cached per index version)
  store.py   search_index / search_doc / search_run
  runner.py  queue handler search_build (read → compare → embed → save) and the refresh schedule
  api.py     REST routes /api/t/{tid}/search-indexes, search-runs
  mcp.py     MCP endpoint /mcp/t/{tid}: tools list_search_indexes and search_index
"""
