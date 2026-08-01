"""Pipeline step: load the gold star schema from the top-N results.

* dim_molecule  -> only molecules referenced by the fact table (source or target),
                   enriched with properties from the silver layer.
* fact_molecule_similarity -> one row per (source, target) top-N pair with the
                   Tanimoto score and the boundary-tie flag, resolved to
                   surrogate keys.

The whole load runs in ONE transaction: TRUNCATE + reload means a mid-load
failure rolls back to the previous mart rather than leaving it empty.

Why TRUNCATE and not DELETE
---------------------------
TRUNCATE takes an ACCESS EXCLUSIVE lock on both tables and holds it until
commit, so any concurrent reader of the tables -- or of the five views built on
them -- blocks for the duration of the load rather than seeing stale rows.
That is a deliberate trade, not an oversight:

* The load is ~1000 fact rows and completes in well under a second, and nothing
  queries the mart concurrently in this pipeline, so the lock window is
  negligible in practice.
* ``TRUNCATE ... RESTART IDENTITY`` resets the BIGSERIAL sequences, which keeps
  ``molecule_key`` values small and stable from run to run. DELETE does not
  reset sequences, so keys would climb on every run unless we added an explicit
  ALTER SEQUENCE -- more code, for no benefit here.

If the fact table ever grew large enough for the lock to matter, the fix would
be to load into ``*_new`` tables and swap them in with ALTER TABLE ... RENAME;
note that PostgreSQL views bind to table OIDs, so the five views would have to
be recreated as part of any such swap.
"""
from __future__ import annotations

import logging

import pandas as pd
from psycopg2.extras import execute_values

from src.config import AppConfig
from src.db import connect
from src.s3.client import S3Store

log = logging.getLogger(__name__)


def _referenced_ids(top_df: pd.DataFrame) -> tuple[str, ...]:
    ids = pd.unique(
        pd.concat([top_df["source_chembl_id"], top_df["target_chembl_id"]])
    )
    return tuple(str(x) for x in ids)


def _warn_on_unresolved(cur, gold: str) -> None:
    """Report staged pairs whose source or target has no dimension row.

    Such rows are dropped by the key-resolution join below. A molecule can have
    a structure (and therefore a fingerprint, and therefore similarity hits)
    while being absent from molecule_dictionary, so this is reachable -- and
    silently losing facts is much worse than a noisy log line.
    """
    cur.execute(
        f"""
        SELECT COUNT(*),
               COALESCE(ARRAY_AGG(DISTINCT missing_chembl_id)
                        FILTER (WHERE missing_chembl_id IS NOT NULL), '{{}}')
        FROM (
            SELECT CASE
                       WHEN sd.molecule_key IS NULL THEN st.source_chembl_id
                       WHEN td.molecule_key IS NULL THEN st.target_chembl_id
                   END AS missing_chembl_id
            FROM _stg_fact st
            LEFT JOIN {gold}.dim_molecule sd ON sd.chembl_id = st.source_chembl_id
            LEFT JOIN {gold}.dim_molecule td ON td.chembl_id = st.target_chembl_id
            WHERE sd.molecule_key IS NULL OR td.molecule_key IS NULL
        ) unresolved
        """
    )
    unresolved, sample = cur.fetchone()
    if unresolved:
        log.warning(
            "%s staged similarity rows reference molecules with no dimension row "
            "and were dropped (missing from molecule_dictionary). Examples: %s",
            unresolved,
            list(sample)[:5],
        )


def load_datamart(
    cfg: AppConfig, s3: S3Store, top_df: pd.DataFrame | None = None
) -> dict:
    """Populate dim + fact. Reads top-N from S3 if ``top_df`` not supplied."""
    if top_df is None:
        top_df = s3.get_parquet(cfg.s3.key("similarity_top", "top10.parquet"))
    if top_df.empty:
        raise ValueError("Top-N result set is empty; nothing to load into the mart.")

    ref_ids = _referenced_ids(top_df)
    silver, gold = cfg.silver_schema, cfg.gold_schema

    with connect(cfg.dwh) as conn, conn.cursor() as cur:
        cur.execute(f"TRUNCATE {gold}.fact_molecule_similarity RESTART IDENTITY CASCADE")
        cur.execute(f"TRUNCATE {gold}.dim_molecule RESTART IDENTITY CASCADE")

        # --- Dimension: only referenced molecules, enriched from silver ---
        cur.execute(
            f"""
            INSERT INTO {gold}.dim_molecule (
                chembl_id, molecule_type, mw_freebase, alogp, psa, cx_logp,
                molecular_species, full_mwt, aromatic_rings, heavy_atoms)
            SELECT md.chembl_id, md.molecule_type, cp.mw_freebase, cp.alogp, cp.psa,
                   cp.cx_logp, cp.molecular_species, cp.full_mwt, cp.aromatic_rings,
                   cp.heavy_atoms
            FROM {silver}.molecule_dictionary md
            LEFT JOIN {silver}.compound_properties cp USING (chembl_id)
            WHERE md.chembl_id = ANY(%s)
            """,
            (list(ref_ids),),
        )
        dim_n = cur.rowcount

        # --- Fact: stage the natural keys, then resolve to surrogate keys ---
        records = list(
            top_df[
                [
                    "source_chembl_id",
                    "target_chembl_id",
                    "tanimoto_score",
                    "has_duplicates_of_last_largest_score",
                ]
            ].itertuples(index=False, name=None)
        )
        cur.execute(
            """CREATE TEMP TABLE _stg_fact (
                   source_chembl_id VARCHAR(20),
                   target_chembl_id VARCHAR(20),
                   tanimoto_score NUMERIC(9, 6),
                   has_duplicates_of_last_largest_score BOOLEAN
               ) ON COMMIT DROP"""
        )
        execute_values(
            cur,
            """INSERT INTO _stg_fact
               (source_chembl_id, target_chembl_id, tanimoto_score,
                has_duplicates_of_last_largest_score)
               VALUES %s""",
            records,
        )

        _warn_on_unresolved(cur, gold)

        cur.execute(
            f"""
            INSERT INTO {gold}.fact_molecule_similarity (
                source_molecule_key, target_molecule_key,
                tanimoto_score, has_duplicates_of_last_largest_score)
            SELECT sd.molecule_key, td.molecule_key,
                   st.tanimoto_score, st.has_duplicates_of_last_largest_score
            FROM _stg_fact st
            JOIN {gold}.dim_molecule sd ON sd.chembl_id = st.source_chembl_id
            JOIN {gold}.dim_molecule td ON td.chembl_id = st.target_chembl_id
            """
        )
        fact_n = cur.rowcount

    log.info("Loaded mart: %s dim rows, %s fact rows", dim_n, fact_n)
    return {"dim_molecule": dim_n, "fact_molecule_similarity": fact_n}
