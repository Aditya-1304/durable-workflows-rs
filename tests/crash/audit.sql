CREATE TABLE ledger (entry TEXT NOT NULL);

CREATE TABLE write_audit (
  what           TEXT   NOT NULL,
  writer_epoch   BIGINT,
  workflow_epoch BIGINT NOT NULL
);

CREATE FUNCTION audit_step() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO write_audit
  SELECT 'step ' || NEW.name,
         NULLIF(current_setting('durable.writer_epoch', true), '')::bigint,
         epoch
  FROM workflows WHERE id = NEW.workflow_id;
  RETURN NEW;
END $$;

CREATE TRIGGER audit_step BEFORE INSERT ON steps
  FOR EACH ROW EXECUTE FUNCTION audit_step();

CREATE FUNCTION audit_status() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO write_audit VALUES (
    'status ' || NEW.status,
    NULLIF(current_setting('durable.writer_epoch', true), '')::bigint,
    OLD.epoch);
  RETURN NEW;
END $$;

CREATE TRIGGER audit_status BEFORE UPDATE ON workflows
  FOR EACH ROW
  WHEN (OLD.status = 'RUNNING'
        AND (NEW.status IN ('SUCCESS', 'ERROR', 'NONDETERMINISTIC')
             OR (NEW.status = 'ENQUEUED' AND NEW.wait_reason IS NOT NULL)))
  EXECUTE FUNCTION audit_status();
