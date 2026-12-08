-- Agent prompt versions. KAP keeps an agent's system prompt but never returns it, so the
-- platform keeps every saved version (and the console's blocks) for the console to show.
create table prompt_version (
  tenant_id  uuid not null,
  agent      text not null,                    -- KAP agent name, lower case
  n          integer not null,                 -- 1, 2, 3 … per agent
  text       text not null,                    -- the prompt as sent to KAP
  blocks     jsonb not null default '[]',      -- the console's prompt builder blocks
  by_user    text not null default '',
  note       text not null default '',
  at         timestamptz not null default now(),
  primary key (tenant_id, agent, n)
);
