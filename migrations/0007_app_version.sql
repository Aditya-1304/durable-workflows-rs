ALTER TABLE workflows ADD COLUMN app_version TEXT NOT NULL DEFAULT 'v1';

DROP INDEX workflows_dequeue;
CREATE INDEX workflows_dequeue ON workflows (queue_name, app_version, priority, created_at)
  WHERE status = 'ENQUEUED';
