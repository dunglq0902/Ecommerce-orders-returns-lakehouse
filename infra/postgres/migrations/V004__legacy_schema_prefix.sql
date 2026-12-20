-- Preserve the full historical v2_ namespace on upgrades without expanding ordinary prefixes.
ALTER TABLE shoplake.pipeline_runs
    DROP CONSTRAINT pipeline_runs_schema_prefix_check,
    ADD CONSTRAINT pipeline_runs_schema_prefix_check CHECK (schema_prefix ~ '^(?:[a-z][a-z0-9_]{0,39}|v2_[a-z0-9][a-z0-9_]{0,39})$');

ALTER TABLE shoplake.datasets
    DROP CONSTRAINT datasets_schema_prefix_check,
    ADD CONSTRAINT datasets_schema_prefix_check CHECK (schema_prefix ~ '^(?:[a-z][a-z0-9_]{0,39}|v2_[a-z0-9][a-z0-9_]{0,39})$');

CREATE OR REPLACE FUNCTION shoplake.bind_dataset_scope(p_dataset text, p_warehouse text, p_prefix text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    dataset shoplake.datasets%ROWTYPE;
BEGIN
    IF p_prefix IS NULL OR p_prefix !~ '^(?:[a-z][a-z0-9_]{0,39}|v2_[a-z0-9][a-z0-9_]{0,39})$' THEN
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
