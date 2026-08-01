"""Tests for the optional legacy-property backfill step."""
from types import SimpleNamespace

from src.datamart.backfill import backfill_legacy_properties


def _cfg(path):
    return SimpleNamespace(
        legacy_props_path=path, gold_schema="gold", dwh=None,
        s3=SimpleNamespace(region="eu-central-1"),
    )


def test_noop_when_path_unset(monkeypatch):
    # Must not touch the DB when no source is configured.
    import src.datamart.backfill as bf

    def _boom(*_a, **_k):
        raise AssertionError("connect() should not be called")

    monkeypatch.setattr(bf, "connect", _boom)
    assert backfill_legacy_properties(_cfg(None)) == 0
    assert backfill_legacy_properties(_cfg("")) == 0


def test_raises_on_missing_columns(monkeypatch, tmp_path):
    import pandas as pd

    src = tmp_path / "legacy.csv"
    pd.DataFrame({"chembl_id": ["CHEMBL25"], "cx_logp": [1.2]}).to_csv(src, index=False)

    try:
        backfill_legacy_properties(_cfg(str(src)))
        assert False, "expected ValueError for missing molecular_species"
    except ValueError as exc:
        assert "molecular_species" in str(exc)
