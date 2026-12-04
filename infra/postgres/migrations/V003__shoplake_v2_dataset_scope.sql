ALTER TABLE shoplake_v2.datasets ADD COLUMN schema_prefix text
    CHECK (schema_prefix ~ '^v2_[a-z0-9][a-z0-9_]{0,39}$');

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM shoplake_v2.pipeline_runs GROUP BY dataset_id HAVING count(DISTINCT schema_prefix) > 1
    ) THEN
        RAISE EXCEPTION 'Resolve the datasets with multiple run scopes before migrating';
    END IF;
END;
$$;

UPDATE shoplake_v2.datasets AS d
SET schema_prefix = prior.schema_prefix
FROM (
    SELECT dataset_id, min(schema_prefix) AS schema_prefix FROM shoplake_v2.pipeline_runs GROUP BY dataset_id
) AS prior
WHERE d.dataset_id = prior.dataset_id;

ALTER TABLE shoplake_v2.datasets ADD UNIQUE (warehouse_key, schema_prefix);

CREATE FUNCTION shoplake_v2.bind_dataset_scope(p_dataset text, p_warehouse text, p_prefix text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    dataset shoplake_v2.datasets%ROWTYPE;
BEGIN
    IF p_prefix IS NULL OR p_prefix !~ '^v2_[a-z0-9][a-z0-9_]{0,39}$' THEN
        RAISE EXCEPTION 'Invalid V2 dataset prefix';
    END IF;
    SELECT * INTO STRICT dataset FROM shoplake_v2.datasets WHERE dataset_id = p_dataset FOR UPDATE;
    IF dataset.warehouse_key IS DISTINCT FROM p_warehouse THEN
        RAISE EXCEPTION 'V2 dataset is assigned to a different warehouse';
    END IF;
    IF dataset.schema_prefix IS NULL THEN
        UPDATE shoplake_v2.datasets SET schema_prefix = p_prefix WHERE dataset_id = p_dataset;
    ELSIF dataset.schema_prefix <> p_prefix THEN
        RAISE EXCEPTION 'V2 dataset is already assigned to schema prefix %', dataset.schema_prefix;
    END IF;
END;
$$;

CREATE FUNCTION shoplake_v2.guard_run_scope()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM shoplake_v2.bind_dataset_scope(NEW.dataset_id, NEW.warehouse_key, NEW.schema_prefix);
    RETURN NEW;
END;
$$;

CREATE TRIGGER enforce_run_scope BEFORE INSERT OR UPDATE OF dataset_id, warehouse_key, schema_prefix
ON shoplake_v2.pipeline_runs FOR EACH ROW EXECUTE FUNCTION shoplake_v2.guard_run_scope();
