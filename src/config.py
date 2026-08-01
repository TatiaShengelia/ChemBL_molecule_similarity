"""Central configuration loader.

Combines the static YAML config (``config/config.yaml``) with secrets and
environment-specific values supplied through environment variables. Nothing
secret is ever hard-coded here.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Dict

import yaml

_PROJECT_ROOT = Path(__file__).resolve().parents[1]
_CONFIG_PATH = Path(os.getenv("APP_CONFIG_PATH", _PROJECT_ROOT / "config" / "config.yaml"))


def _env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None:
        raise KeyError(f"Required environment variable {name!r} is not set")
    return value


@dataclass(frozen=True)
class DbConfig:
    host: str
    port: int
    dbname: str
    user: str
    password: str

    @property
    def dsn(self) -> str:
        return (
            f"postgresql://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.dbname}"
        )


@dataclass(frozen=True)
class S3Config:
    bucket: str
    prefix: str
    region: str
    layout: Dict[str, str]

    def key(self, section: str, *parts: str) -> str:
        base = f"{self.prefix.rstrip('/')}/{self.layout[section]}"
        return "/".join([base, *parts]) if parts else base

    def root(self, *parts: str) -> str:
        """A key directly under the prefix, outside any layout section."""
        base = self.prefix.rstrip("/")
        return "/".join([base, *parts]) if parts else base


@dataclass(frozen=True)
class AppConfig:
    fp_radius: int
    fp_nbits: int
    fp_chunk_size: int
    chosen_molecule_limit: int
    top_n: int
    score_precision: int
    scoring_chunk_size: int
    silver_schema: str
    gold_schema: str
    # ChEMBL web-service ingestion
    api_base_url: str
    api_page_size: int
    api_rate_limit_per_sec: float
    api_max_retries: int
    api_db_batch: int
    api_fetch_workers: int
    land_bronze: bool
    ingest_molecule_limit: int | None
    ingest_id_lookup_limit: int | None
    source_ids_path: str | None
    legacy_props_path: str | None
    dwh: DbConfig
    s3: S3Config
    teams_webhook_url: str = field(default="", repr=False)


@lru_cache(maxsize=1)
def _yaml() -> dict:
    with open(_CONFIG_PATH, "r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _optional_int(name: str) -> int | None:
    raw = os.getenv(name, "").strip()
    return int(raw) if raw else None


def _bool_env(name: str, default: bool) -> bool:
    raw = os.getenv(name, "").strip().lower()
    if not raw:
        return bool(default)
    return raw in {"1", "true", "yes", "on"}


@lru_cache(maxsize=1)
def get_config() -> AppConfig:
    y = _yaml()
    api = y["chembl_api"]
    return AppConfig(
        fp_radius=int(os.getenv("FP_RADIUS", y["fingerprints"]["radius"])),
        fp_nbits=int(os.getenv("FP_NBITS", y["fingerprints"]["n_bits"])),
        fp_chunk_size=int(os.getenv("FP_CHUNK_SIZE", y["fingerprints"]["chunk_size"])),
        chosen_molecule_limit=int(
            os.getenv("CHOSEN_MOLECULE_LIMIT", y["similarity"]["chosen_molecule_limit"])
        ),
        top_n=int(os.getenv("TOP_N", y["similarity"]["top_n"])),
        score_precision=int(y["similarity"]["score_precision"]),
        scoring_chunk_size=int(
            os.getenv("SCORING_CHUNK_SIZE", y["similarity"]["scoring_chunk_size"])
        ),
        silver_schema=y["dwh"]["silver_schema"],
        gold_schema=y["dwh"]["gold_schema"],
        api_base_url=os.getenv("CHEMBL_API_BASE_URL", api["base_url"]),
        api_page_size=int(os.getenv("CHEMBL_PAGE_SIZE", api["page_size"])),
        api_rate_limit_per_sec=float(
            os.getenv("CHEMBL_RATE_LIMIT_PER_SEC", api["rate_limit_per_sec"])
        ),
        api_max_retries=int(os.getenv("CHEMBL_MAX_RETRIES", api["max_retries"])),
        api_db_batch=int(os.getenv("CHEMBL_DB_BATCH", api["db_batch"])),
        api_fetch_workers=int(os.getenv("CHEMBL_FETCH_WORKERS", api["fetch_workers"])),
        land_bronze=_bool_env("BRONZE_ENABLED", api["land_bronze"]),
        ingest_molecule_limit=_optional_int("INGEST_MOLECULE_LIMIT"),
        ingest_id_lookup_limit=_optional_int("INGEST_ID_LOOKUP_LIMIT"),
        source_ids_path=(os.getenv("SOURCE_IDS_PATH", "").strip() or None),
        legacy_props_path=(os.getenv("LEGACY_PROPS_PATH", "").strip() or None),
        dwh=DbConfig(
            host=_env("DWH_HOST", "localhost"),
            port=int(_env("DWH_PORT", "5432")),
            dbname=_env("DWH_DB", "chembl_dwh"),
            user=_env("DWH_USER", "airflow"),
            password=_env("DWH_PASSWORD", "airflow"),
        ),
        s3=S3Config(
            bucket=_env("S3_BUCKET"),
            prefix=os.getenv("S3_PREFIX", "final_task/shengelia_tatia"),
            region=os.getenv("AWS_DEFAULT_REGION", "eu-central-1"),
            layout=y["s3"]["layout"],
        ),
        teams_webhook_url=os.getenv("TEAMS_WEBHOOK_URL", ""),
    )
