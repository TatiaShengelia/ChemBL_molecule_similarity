"""Config loader smoke tests (uses env vars, no external services)."""
import importlib


def _reload_with(monkeypatch, **env):
    base = {
        "S3_BUCKET": "my-bucket",
        "S3_PREFIX": "final_task/shengelia_tatia",
        "DWH_HOST": "h", "DWH_PORT": "5432", "DWH_DB": "d",
        "DWH_USER": "u", "DWH_PASSWORD": "p",
        "FP_NBITS": "2048", "TOP_N": "10",
    }
    base.update(env)
    for key, value in base.items():
        monkeypatch.setenv(key, value)

    import src.config as config
    importlib.reload(config)
    return config.get_config()


def test_config_reads_env(monkeypatch):
    cfg = _reload_with(monkeypatch)

    assert cfg.fp_nbits == 2048
    assert cfg.top_n == 10
    assert cfg.s3.bucket == "my-bucket"
    # S3 key builder respects the prefix + layout from YAML.
    assert cfg.s3.key("fingerprints").startswith("final_task/shengelia_tatia/")
    assert cfg.dwh.dsn.startswith("postgresql://u:p@h:5432/d")


def test_schemas_follow_medallion_naming(monkeypatch):
    cfg = _reload_with(monkeypatch)
    assert cfg.silver_schema == "silver"
    assert cfg.gold_schema == "gold"


def test_endpoint_limits_are_independent(monkeypatch):
    """The two ChEMBL endpoints are paged separately and must cap separately."""
    cfg = _reload_with(
        monkeypatch, INGEST_MOLECULE_LIMIT="500", INGEST_ID_LOOKUP_LIMIT="42"
    )
    assert cfg.ingest_molecule_limit == 500
    assert cfg.ingest_id_lookup_limit == 42


def test_optional_paths_default_to_none(monkeypatch):
    monkeypatch.delenv("SOURCE_IDS_PATH", raising=False)
    monkeypatch.delenv("LEGACY_PROPS_PATH", raising=False)
    cfg = _reload_with(monkeypatch)
    assert cfg.source_ids_path is None
    assert cfg.legacy_props_path is None


def test_sources_key_is_in_s3_layout(monkeypatch):
    cfg = _reload_with(monkeypatch)
    key = cfg.s3.key("sources", "source_molecules.parquet")
    assert key == "final_task/shengelia_tatia/sources/source_molecules.parquet"
