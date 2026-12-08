-- The current message rewritten as a standalone question when the conversation so far is needed to understand
-- it ("what about 2024?" -> "How was Qatar's economy in 2024?"); the router writes it, every later step reads it.
alter table wf_run add column question text;
