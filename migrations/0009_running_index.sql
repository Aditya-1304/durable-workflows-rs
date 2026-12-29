CREATE INDEX workflows_running ON workflows (app_version)
  WHERE left(status, 7) = 'RUNNING';
