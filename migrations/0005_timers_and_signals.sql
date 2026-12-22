ALTER TABLE workflows ADD COLUMN wait_reason TEXT;

CREATE TABLE notifications (
  id               BIGSERIAL PRIMARY KEY,
  workflow_id      UUID NOT NULL REFERENCES workflows(id),
  topic            TEXT NOT NULL,
  message_id       TEXT NOT NULL UNIQUE,
  payload          JSONB NOT NULL,
  consumed_by_step INT,
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX notifications_pending ON notifications (workflow_id, topic, id)
  WHERE consumed_by_step IS NULL;

CREATE TABLE workflow_events (
  workflow_id UUID NOT NULL REFERENCES workflows(id),
  key         TEXT NOT NULL,
  value       JSONB NOT NULL,
  PRIMARY KEY (workflow_id, key)
);
