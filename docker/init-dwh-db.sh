#!/bin/bash
# Creates the DWH database inside the Airflow metadata Postgres on first boot.
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<-SQL
    SELECT 'CREATE DATABASE chembl_dwh'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'chembl_dwh')\gexec
SQL
