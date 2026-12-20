ALTER TABLE shoplake.datasets ADD COLUMN schema_prefix text
    CHECK (schema_prefix ~ '^[a-z][a-z0-9_]{0,39}$');

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM shoplake.pipeline_runs GROUP BY dataset_id HAVING count(DISTINCT schema_prefix) > 1
    ) THEN
        RAISE EXCEPTION 'Resolve the datasets with multiple run scopes before migrating';
    END IF;
END;
$$;

UPDATE shoplake.datasets AS d
SET schema_prefix = prior.schema_prefix
FROM (
    SELECT dataset_id, min(schema_prefix) AS schema_prefix FROM shoplake.pipeline_runs GROUP BY dataset_id
) AS prior
WHERE d.dataset_id = prior.dataset_id;

ALTER TABLE shoplake.datasets ADD UNIQUE (warehouse_key, schema_prefix);

CREATE FUNCTION shoplake.bind_dataset_scope(p_dataset text, p_warehouse text, p_prefix text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    dataset shoplake.datasets%ROWTYPE;
BEGIN
    IF p_prefix IS NULL OR p_prefix !~ '^[a-z][a-z0-9_]{0,39}$' THEN
        RAISE EXCEPTION 'Invalid dataset prefix';
    END IF;
    SELECT * INTO STRICT dataset FROM shoplake.datasets WHERE dataset_id = p_dataset FOR UPDATE;
    IF dataset.warehouse_key IS DISTINCT FROM p_warehouse THEN
        RAISE EXCEPTION 'Dataset is assigned to a different warehouse';
    END IF;
    IF dataset.schema_prefix IS NULL THEN
        UPDATE shoplake.datasets SET schema_prefix = p_prefix WHERE dataset_id = p_dataset;
    ELSIF dataset.schema_prefix <> p_prefix THEN
        RAISE EXCEPTION 'Dataset is already assigned to schema prefix %', dataset.schema_prefix;
    END IF;
END;
$$;

CREATE FUNCTION shoplake.guard_run_scope()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM shoplake.bind_dataset_scope(NEW.dataset_id, NEW.warehouse_key, NEW.schema_prefix);
    RETURN NEW;
END;
$$;

CREATE TRIGGER enforce_run_scope BEFORE INSERT OR UPDATE OF dataset_id, warehouse_key, schema_prefix
ON shoplake.pipeline_runs FOR EACH ROW EXECUTE FUNCTION shoplake.guard_run_scope();
