-- How well a succeeded run's answer is grounded in what its steps found, measured in code when the run ends
-- (workflows/grounding.py): figures found in the source data, indicators with a source, problems, assessment.
-- Read by the console's AI Confidence Hub. Null for runs that did not succeed or ended before this column existed.
alter table wf_run add column grounding jsonb;
