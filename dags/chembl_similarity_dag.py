"""Airflow DAG orchestrating the ChEMBL molecule-similarity pipeline.

Flow:
    check_s3_access
        -> init_dwh
        -> ingest_chembl
        -> build_fingerprints
        -> similarity_search
        -> load_datamart
        -> backfill_legacy_properties
        -> create_views

Every task fails over to a Microsoft Teams notification via
``airflow_failure_callback``.
"""
from __future__ import annotations

import glob
import os
from datetime import datetime, timedelta
from typing import Any, Dict

from airflow import DAG
from airflow.operators.python import PythonOperator

from src.config import get_config
from src.datamart.backfill import backfill_legacy_properties
from src.datamart.loader import load_datamart
from src.db import run_sql_file
from src.fingerprints.build import build_fingerprints
from src.ingestion.chembl_api import ingest_all
from src.notifications.teams import airflow_failure_callback
from src.s3.client import S3Store
from src.similarity.search import run_similarity_search

PROJECT_ROOT = os.getenv("PROJECT_ROOT", "/opt/airflow/project")
SQL_DDL = os.path.join(PROJECT_ROOT, "sql", "ddl")
SQL_VIEWS = os.path.join(PROJECT_ROOT, "sql", "views")


def _s3(cfg) -> S3Store:
    return S3Store(bucket=cfg.s3.bucket, region=cfg.s3.region)


# --- task callables ------------------------------------------------------
def task_preflight(**_):
    # Runs first, and deliberately before the ingest: the first real S3 write
    # otherwise happens in build_fingerprints, hours later, so a bad bucket or
    # missing s3:PutObject would only surface after the whole ChEMBL ingest.
    cfg = get_config()
    return _s3(cfg).preflight(cfg.s3.root("_preflight.txt"))


def task_init_dwh(**_):
    cfg = get_config()
    for path in sorted(glob.glob(os.path.join(SQL_DDL, "*.sql"))):
        run_sql_file(cfg.dwh, path)


def task_ingest(**_):
    # S3 is passed so raw API pages land in the bronze layer as they arrive.
    cfg = get_config()
    return ingest_all(cfg, _s3(cfg))


def task_fingerprints(**_):
    cfg = get_config()
    return build_fingerprints(cfg, _s3(cfg))


def task_similarity(**_):
    cfg = get_config()
    run_similarity_search(cfg, _s3(cfg))


def task_load_mart(**_):
    cfg = get_config()
    return load_datamart(cfg, _s3(cfg))


def task_backfill(**_):
    # Optional: fills NULL cx_logp / molecular_species from a legacy ChEMBL
    # release if LEGACY_PROPS_PATH is set; otherwise a no-op.
    cfg = get_config()
    return backfill_legacy_properties(cfg)


def task_create_views(**_):
    cfg = get_config()
    for path in sorted(glob.glob(os.path.join(SQL_VIEWS, "*.sql"))):
        run_sql_file(cfg.dwh, path)


default_args = {
    "owner": "shengelia_tatia",
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
    "on_failure_callback": airflow_failure_callback,
}

# The ingest is a multi-hour job against a third-party service that does go
# down (observed: the whole ChEMBL API returning HTTP 500 for ~an hour). One
# retry after 3 minutes cannot ride that out, so this task gets a longer,
# more patient policy -- roughly 45 minutes of tolerance. It is safe to retry
# aggressively because the task resumes from silver.ingest_checkpoint rather
# than restarting.
#
# Deliberately NOT applied to the other tasks: check_s3_access exists to fail
# fast on a misconfiguration, and waiting 45 minutes to be told the bucket name
# is wrong would defeat its purpose.
# Annotated Dict[str, Any] rather than left to inference: the mixed int /
# timedelta values would otherwise be inferred as dict[str, object], which
# cannot be **-unpacked into PythonOperator's typed keyword arguments.
INGEST_RETRY_ARGS: Dict[str, Any] = {
    "retries": 3,
    "retry_delay": timedelta(minutes=15),
}

with DAG(
    dag_id="chembl_molecule_similarity",
    description="Ingest ChEMBL, fingerprint, Tanimoto top-10, build data mart & views",
    default_args=default_args,
    # `schedule` is the modern spelling; `schedule_interval` was deprecated in
    # Airflow 2.4 and removed in 3.x. None = manual / on-demand only, which is
    # deliberate: see "Why there is no schedule" in the README.
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["chembl", "cheminformatics", "dwh"],
) as dag:
    preflight = PythonOperator(
        task_id="check_s3_access", python_callable=task_preflight
    )
    init_dwh = PythonOperator(task_id="init_dwh", python_callable=task_init_dwh)
    ingest = PythonOperator(
        task_id="ingest_chembl", python_callable=task_ingest, **INGEST_RETRY_ARGS
    )
    fingerprints = PythonOperator(
        task_id="build_fingerprints", python_callable=task_fingerprints
    )
    similarity = PythonOperator(
        task_id="similarity_search", python_callable=task_similarity
    )
    load_mart = PythonOperator(task_id="load_datamart", python_callable=task_load_mart)
    backfill = PythonOperator(
        task_id="backfill_legacy_properties", python_callable=task_backfill
    )
    create_views = PythonOperator(
        task_id="create_views", python_callable=task_create_views
    )

    (
        preflight
        >> init_dwh
        >> ingest
        >> fingerprints
        >> similarity
        >> load_mart
        >> backfill
        >> create_views
    )
