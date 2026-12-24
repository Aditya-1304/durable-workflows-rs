ALTER TABLE workflows ADD COLUMN parent_id UUID REFERENCES workflows(id);

ALTER TABLE workflows DROP CONSTRAINT workflows_status_check;
ALTER TABLE workflows ADD CONSTRAINT workflows_status_check
  CHECK (status IN ('ENQUEUED','RUNNING','SUCCESS','ERROR','NONDETERMINISTIC','CANCELLED'));
