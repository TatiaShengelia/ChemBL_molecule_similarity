"""DAG integrity checks.

A top-level import error in a DAG file does not fail one task -- it removes the
whole DAG from the Airflow UI with only an import-error banner. These tests
catch that in CI instead of at trigger time.

Airflow ships in the Docker image, not in requirements.txt, so these are skipped
on a bare local checkout and run inside the container.
"""
import os

import pytest

airflow = pytest.importorskip("airflow")  # noqa: F841

from airflow.models import DagBag  # noqa: E402

DAG_ID = "chembl_molecule_similarity"
EXPECTED_TASKS = {
    "init_dwh",
    "ingest_chembl",
    "build_fingerprints",
    "similarity_search",
    "load_datamart",
    "backfill_legacy_properties",
    "create_views",
}


def _dags_folder():
    """Locate the DAG folder both in a local checkout and inside the container.

    Docker mounts the project under /opt/airflow/project but the DAGs at
    /opt/airflow/dags, so the repo-relative path does not exist there.
    """
    candidates = [
        os.path.join(os.path.dirname(os.path.dirname(__file__)), "dags"),
        os.environ.get("AIRFLOW__CORE__DAGS_FOLDER", ""),
        "/opt/airflow/dags",
    ]
    for candidate in candidates:
        if candidate and os.path.isdir(candidate):
            return candidate
    raise RuntimeError(f"No DAG folder found; tried {candidates}")


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=_dags_folder(), include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, f"DAG import errors: {dagbag.import_errors}"


def test_dag_is_registered(dagbag):
    assert DAG_ID in dagbag.dags


def test_expected_tasks_are_present(dagbag):
    assert set(dagbag.dags[DAG_ID].task_ids) == EXPECTED_TASKS


def test_pipeline_order_is_linear(dagbag):
    dag = dagbag.dags[DAG_ID]
    order = [
        "init_dwh",
        "ingest_chembl",
        "build_fingerprints",
        "similarity_search",
        "load_datamart",
        "backfill_legacy_properties",
        "create_views",
    ]
    for upstream, downstream in zip(order, order[1:]):
        assert downstream in dag.get_task(upstream).downstream_task_ids


def test_every_task_alerts_on_failure(dagbag):
    """The failure-notification requirement: no task may fail silently."""
    for task in dagbag.dags[DAG_ID].tasks:
        assert task.on_failure_callback is not None, task.task_id
