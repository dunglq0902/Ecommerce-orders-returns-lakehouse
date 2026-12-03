#!/bin/sh
set -eu
# Executed only for a new PostgreSQL data directory. psql quotes values safely.
psql --username "$POSTGRES_USER" --dbname postgres --set ON_ERROR_STOP=1 \
  --set catalog_password="$CATALOG_PASSWORD" \
  --set ops_password="$OPS_PASSWORD" \
  --set airflow_password="$AIRFLOW_PASSWORD" <<'SQL'
CREATE ROLE shoplake_catalog LOGIN PASSWORD :'catalog_password';
CREATE ROLE shoplake_ops LOGIN PASSWORD :'ops_password';
CREATE ROLE shoplake_airflow LOGIN PASSWORD :'airflow_password';
CREATE DATABASE catalog OWNER shoplake_catalog;
CREATE DATABASE ops OWNER shoplake_ops;
CREATE DATABASE airflow2 OWNER shoplake_airflow;
REVOKE CONNECT ON DATABASE catalog FROM PUBLIC;
REVOKE CONNECT ON DATABASE ops FROM PUBLIC;
REVOKE CONNECT ON DATABASE airflow2 FROM PUBLIC;
GRANT CONNECT ON DATABASE catalog TO shoplake_catalog;
GRANT CONNECT ON DATABASE ops TO shoplake_ops;
GRANT CONNECT ON DATABASE airflow2 TO shoplake_airflow;
SQL
