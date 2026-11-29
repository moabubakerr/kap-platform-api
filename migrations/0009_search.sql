-- Search indexes: a copy of a source table indexed by the platform (keywords + meaning), searched by
-- KAP agents through the platform's MCP tools (search_index, list_search_indexes).
--   search_index — the definition: source table, key, fields with their attributes, row filters, refresh
--   search_doc   — one indexed row: its fields, the searchable text, a content hash, its embedding
--   search_run   — one build / refresh of an index

create table search_index (
  id                uuid primary key default gen_random_uuid(),
  tenant_id         uuid not null,
  name              text not null,                    -- what agents pass as `index`, e.g. rimal_facilities
  description       text not null default '',          -- told to agents: what the index holds
  source_id         uuid not null references pg_source(id) on delete restrict,
  table_name        text not null,                     -- schema.name
  key_column        text not null,
  fields            jsonb not null,                    -- [{name, label, kind, searchable, filterable, retrievable}]
  filters           jsonb not null default '[]',       -- row filters, as in column mappings
  schedule_minutes  int check (schedule_minutes is null or schedule_minutes > 0),
  next_run_at       timestamptz,
  status            text not null default 'new' check (status in ('new', 'building', 'ready', 'failed')),
  version           int not null default 0,            -- bumped by every build that changed something
  doc_count         int not null default 0,
  embedded_count    int not null default 0,
  last_error        text,
  created_at        timestamptz not null default now(),
  updated_at        timestamptz not null default now(),
  unique (tenant_id, name)
);
create index search_index_due on search_index (next_run_at) where schedule_minutes is not null;

create table search_doc (
  index_id    uuid not null references search_index(id) on delete cascade,
  doc_key     text not null,
  fields      jsonb not null,                          -- retrievable and filterable values
  text        text not null,                           -- the searchable text ("Label: value" lines)
  hash        text not null,
  vector      bytea,                                   -- float32 embedding, normalised; null = not embedded
  updated_at  timestamptz not null default now(),
  primary key (index_id, doc_key)
);

create table search_run (
  id           uuid primary key default gen_random_uuid(),
  tenant_id    uuid not null,
  index_id     uuid not null references search_index(id) on delete cascade,
  trigger      text not null check (trigger in ('manual', 'schedule')),
  status       text not null default 'queued' check (status in ('queued', 'running', 'succeeded', 'failed')),
  counts       jsonb,                                  -- {read, new, changed, removed, unchanged, embedded}
  error        text,
  created_at   timestamptz not null default now(),
  started_at   timestamptz,
  finished_at  timestamptz
);
create index search_run_index on search_run (index_id, created_at desc);
