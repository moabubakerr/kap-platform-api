-- Workflow runs started by an application (e.g. the Ask AI chatbot):
--   context  the conversation so far, given to the router, the agents and the checks with the request
--   meta     the caller's references: {source, session_id, message_id, user}; searchable from the console
--   trigger  'app' for runs an application started for one of its users
alter table wf_run add column context text;
alter table wf_run add column meta jsonb not null default '{}';
alter table wf_run drop constraint if exists wf_run_trigger_check;
alter table wf_run add constraint wf_run_trigger_check check (trigger in ('test', 'api', 'eval', 'schedule', 'app'));
create index wf_run_session on wf_run (tenant_id, (meta->>'session_id'), created_at desc) where meta ? 'session_id';
