ALTER TABLE steps ADD COLUMN kind TEXT NOT NULL DEFAULT 'step';

ALTER TABLE workflows DROP CONSTRAINT workflows_status_check;
ALTER TABLE workflows ADD CONSTRAINT workflows_status_check
  CHECK (status IN ('RUNNING','SUCCESS','ERROR','NONDETERMINISTIC'));