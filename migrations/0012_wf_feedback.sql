-- Ratings an application's users gave a workflow run's answer (e.g. Ask AI's "Was this answer useful?"),
-- found by the run's meta.message_id. Append-only, like the application's own log: a new rating adds a row.
create table wf_feedback (
  id          uuid primary key default gen_random_uuid(),
  tenant_id   uuid not null,
  run_id      uuid not null references wf_run(id) on delete cascade,
  rating      smallint not null check (rating between 1 and 5),
  comment     text,
  source      text not null default '',              -- the application, e.g. askai
  message_id  text,
  created_at  timestamptz not null default now()
);
create index wf_feedback_run on wf_feedback (run_id, created_at desc);
create index wf_run_message on wf_run (tenant_id, (meta->>'message_id'), created_at desc) where meta ? 'message_id';
