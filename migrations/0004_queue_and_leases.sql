ALTER TABLE workflows
  ADD COLUMN queue_name       TEXT   NOT NULL DEFAULT 'default',
  ADD COLUMN priority         INT    NOT NULL DEFAULT 0,
  ADD COLUMN executor_id      TEXT,
  ADD COLUMN lease_expires_at TIMESTAMPTZ,
  ADD COLUMN epoch            BIGINT NOT NULL DEFAULT 0,
  ADD COLUMN not_before       TIMESTAMPTZ;

ALTER TABLE workflows DROP CONSTRAINT workflows_status_check;
ALTER TABLE workflows ADD CONSTRAINT workflows_status_check
  CHECK (status IN ('ENQUEUED','RUNNING','SUCCESS','ERROR','NONDETERMINISTIC'));

UPDATE workflows SET status = 'ENQUEUED' WHERE status = 'RUNNING';

CREATE INDEX workflows_dequeue ON workflows (queue_name, priority, created_at)
  WHERE status = 'ENQUEUED';