"""Optional backfill of ChemAxon-derived molecule properties.

`cx_logp` and `molecular_species` were computed by ChemAxon software and are no
longer published in recent ChEMBL releases (they are absent from release 37).
The pipeline therefore stores them as NULL by default. If you have access to an
older ChEMBL release that still contains these columns, you can export a small
lookup file and backfill the dimension with this step.

Expected source: a Parquet or CSV file (local path or ``s3://bucket/key``) with
columns ``chembl_id``, ``cx_logp``, ``molecular_species``. Set its location via
the ``LEGACY_PROPS_PATH`` environment variable. If unset, this step is a no-op.

Generate the lookup from an older release, e.g. against a ChEMBL 33 database:

    COPY (
        SELECT md.chembl_id, cp.cx_logp, cp.molecular_species
        FROM compound_properties cp
        JOIN molecule_dictionary md USING (molregno)
        WHERE cp.cx_logp IS NOT NULL OR cp.molecular_species IS NOT NULL
    ) TO '/tmp/legacy_props.csv' WITH CSV HEADER;
"""
from __future__ import annotations

import logging
from urllib.parse import urlparse

import pandas as pd
from psycopg2.extras import execute_values

from src.config import AppConfig
from src.db import connect
from src.s3.client import S3Store

log = logging.getLogger(__name__)

LEGACY_COLUMNS = ("cx_logp", "molecular_species")


def _read_source(path: str, cfg: AppConfig) -> pd.DataFrame:
    """Load the legacy-property lookup from a local path or an s3:// URI."""
    if path.startswith("s3://"):
        parsed = urlparse(path)
        store = S3Store(bucket=parsed.netloc, region=cfg.s3.region)
        key = parsed.path.lstrip("/")
        if key.endswith(".csv"):
            import io

            return pd.read_csv(io.BytesIO(store.get_bytes(key)))
        return store.get_parquet(key)
    if path.endswith(".csv"):
        return pd.read_csv(path)
    return pd.read_parquet(path)


def backfill_legacy_properties(cfg: AppConfig) -> int:
    """Fill NULL cx_logp / molecular_species in the dimension from a legacy source.

    Returns the number of dimension rows updated (0 if no source is configured).
    """
    path = cfg.legacy_props_path
    if not path:
        log.info("LEGACY_PROPS_PATH not set; skipping legacy property backfill.")
        return 0

    df = _read_source(path, cfg)
    required = {"chembl_id", *LEGACY_COLUMNS}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Legacy source is missing required columns: {sorted(missing)}")

    df = df[["chembl_id", *LEGACY_COLUMNS]].astype(object).where(pd.notnull(df), None)
    records = list(df.itertuples(index=False, name=None))
    if not records:
        log.info("Legacy source contained no rows; nothing to backfill.")
        return 0

    gold = cfg.gold_schema
    with connect(cfg.dwh) as conn, conn.cursor() as cur:
        cur.execute(
            """CREATE TEMP TABLE _legacy_props (
                   chembl_id VARCHAR(20),
                   cx_logp NUMERIC(12, 2),
                   molecular_species VARCHAR(50)
               ) ON COMMIT DROP"""
        )
        execute_values(cur, "INSERT INTO _legacy_props VALUES %s", records)
        cur.execute(
            f"""
            UPDATE {gold}.dim_molecule d
            SET cx_logp = COALESCE(d.cx_logp, l.cx_logp),
                molecular_species = COALESCE(d.molecular_species, l.molecular_species)
            FROM _legacy_props l
            WHERE d.chembl_id = l.chembl_id
              AND (d.cx_logp IS NULL OR d.molecular_species IS NULL)
            """
        )
        updated = cur.rowcount
    log.info("Backfilled legacy properties for %s dimension rows", updated)
    return updated
