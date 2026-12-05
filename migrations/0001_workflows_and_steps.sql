CREATE TABLE workflows (
  id          UUID PRIMARY KEY,
  name        TEXT NOT NULL,
  input       JSONB NOT NULL,
  status      TEXT NOT NULL CHECK (status IN ('RUNNING','SUCCESS','ERROR')),
  output      JSONB,
  error       TEXT,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE steps (
  workflow_id  UUID NOT NULL REFERENCES workflows(id),
  step_id      INT  NOT NULL,
  name         TEXT NOT NULL,
  output       JSONB,
  error        TEXT,
  completed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (workflow_id, step_id)
);