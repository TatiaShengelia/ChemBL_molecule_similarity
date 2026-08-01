"""Tests for the gold-layer loader.

No PostgreSQL is required: the connection is replaced with a recorder so the
tests can assert on the SQL the loader actually issues (truncate order, star
schema shape, referenced-molecule filtering).
"""
import logging
from types import SimpleNamespace

import pandas as pd
import pytest

import src.datamart.loader as loader
from src.datamart.loader import _referenced_ids, load_datamart

TOP_DF = pd.DataFrame(
    {
        "source_chembl_id": ["CHEMBL1", "CHEMBL1", "CHEMBL2"],
        "target_chembl_id": ["CHEMBL2", "CHEMBL3", "CHEMBL1"],
        "tanimoto_score": [0.9, 0.8, 0.9],
        "has_duplicates_of_last_largest_score": [False, True, False],
    }
)


class _FakeCursor:
    """Records SQL instead of executing it."""

    def __init__(self, statements, unresolved=(0, [])):
        self.statements = statements
        self.rowcount = 3
        self._unresolved = unresolved

    def execute(self, sql, params=None):
        self.statements.append((" ".join(sql.split()), params))

    def fetchone(self):
        return self._unresolved

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False


class _FakeConn:
    def __init__(self, cursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False


@pytest.fixture
def recorder(monkeypatch):
    """Patch connect()/execute_values() and hand back the recorded statements."""
    statements = []
    state = SimpleNamespace(statements=statements, unresolved=(0, []))

    def _connect(_cfg):
        return _FakeConn(_FakeCursor(statements, state.unresolved))

    monkeypatch.setattr(loader, "connect", _connect)
    monkeypatch.setattr(loader, "execute_values", lambda *a, **k: None)
    return state


def _cfg():
    return SimpleNamespace(
        silver_schema="silver", gold_schema="gold", dwh=None, s3=None
    )


def _sql(state):
    return [sql for sql, _params in state.statements]


# --- pure helpers ---------------------------------------------------------
def test_referenced_ids_unions_sources_and_targets_without_duplicates():
    assert sorted(_referenced_ids(TOP_DF)) == ["CHEMBL1", "CHEMBL2", "CHEMBL3"]


def test_empty_top_n_is_rejected():
    empty = TOP_DF.iloc[0:0]
    with pytest.raises(ValueError, match="empty"):
        load_datamart(_cfg(), s3=None, top_df=empty)


# --- load behaviour -------------------------------------------------------
def test_fact_is_truncated_before_dimension(recorder):
    load_datamart(_cfg(), s3=None, top_df=TOP_DF)
    sql = _sql(recorder)
    # The fact references dim_molecule, so it must be emptied first.
    assert "TRUNCATE gold.fact_molecule_similarity" in sql[0]
    assert "TRUNCATE gold.dim_molecule" in sql[1]


def test_dimension_is_limited_to_referenced_molecules(recorder):
    load_datamart(_cfg(), s3=None, top_df=TOP_DF)
    dim_sql, params = next(
        (s, p) for s, p in recorder.statements if "INSERT INTO gold.dim_molecule" in s
    )
    # Requirement 6a: only molecules referred to by the fact table.
    assert "WHERE md.chembl_id = ANY(%s)" in dim_sql
    assert sorted(params[0]) == ["CHEMBL1", "CHEMBL2", "CHEMBL3"]
    # Properties come from the silver layer.
    assert "silver.molecule_dictionary" in dim_sql
    assert "silver.compound_properties" in dim_sql


def test_fact_stores_surrogate_keys_only(recorder):
    """The fact must carry no natural keys -- chembl_id lives in the dimension."""
    load_datamart(_cfg(), s3=None, top_df=TOP_DF)
    fact_sql = next(
        s for s in _sql(recorder) if "INSERT INTO gold.fact_molecule_similarity" in s
    )
    columns = fact_sql.split("INSERT INTO gold.fact_molecule_similarity (")[1]
    columns = columns.split(")")[0]
    assert "chembl_id" not in columns
    assert "source_molecule_key" in columns
    assert "target_molecule_key" in columns


def test_unresolved_pairs_are_reported_not_swallowed(recorder, caplog):
    recorder.unresolved = (7, ["CHEMBL_MISSING"])
    with caplog.at_level(logging.WARNING):
        load_datamart(_cfg(), s3=None, top_df=TOP_DF)
    assert "7 staged similarity rows" in caplog.text
    assert "CHEMBL_MISSING" in caplog.text


def test_reads_top_n_from_s3_when_not_supplied(recorder):
    calls = []

    class _FakeS3:
        def get_parquet(self, key):
            calls.append(key)
            return TOP_DF

    cfg = SimpleNamespace(
        silver_schema="silver",
        gold_schema="gold",
        dwh=None,
        s3=SimpleNamespace(key=lambda *parts: "/".join(parts)),
    )
    load_datamart(cfg, s3=_FakeS3())
    assert calls == ["similarity_top/top10.parquet"]
