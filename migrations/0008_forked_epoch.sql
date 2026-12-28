UPDATE workflows w SET epoch = 1
WHERE epoch = 0 AND status = 'ENQUEUED'
  AND EXISTS (SELECT 1 FROM steps s WHERE s.workflow_id = w.id);
