"""Pipeline step: compute Morgan fingerprints for all compound structures and
store them as Parquet files in S3."""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import List

import pandas as pd

from src.config import AppConfig
from src.db import connect
from src.fingerprints.morgan import iter_fingerprints
from src.s3.client import S3Store

log = logging.getLogger(__name__)

MANIFEST_NAME = "_manifest.json"


def _fetch_structures(cfg: AppConfig, batch: int):
    """Stream (chembl_id, canonical_smiles) rows from the silver layer."""
    sql = f"""
        SELECT cs.chembl_id, cs.canonical_smiles
        FROM {cfg.silver_schema}.compound_structures cs
        WHERE cs.canonical_smiles IS NOT NULL
    """
    with connect(cfg.dwh) as conn:
        cur = conn.cursor(name="cur_structures")
        cur.itersize = batch
        cur.execute(sql)
        while True:
            rows = cur.fetchmany(batch)
            if not rows:
                break
            yield rows
        cur.close()


def build_fingerprints(cfg: AppConfig, s3: S3Store) -> List[str]:
    """Compute fingerprints in chunks and upload each chunk as a Parquet file.

    Each file carries ``canonical_smiles`` alongside the packed fingerprint, so
    the objects in S3 are genuinely "files with compound structures" (task step
    3) and the similarity step never has to go back to the database.

    A ``_manifest.json`` listing exactly the parts this run wrote is uploaded
    last. The similarity step reads that manifest instead of listing the
    prefix, which matters because part files are named deterministically
    (`part-00000`, `part-00001`, ...) and overwritten by name: if an earlier run
    produced *more* parts, the leftovers would otherwise be picked up as part of
    the corpus. The manifest also records the fingerprint parameters, so
    changing ``FP_NBITS`` fails loudly instead of corrupting the reshape.

    Returns the list of S3 keys written.
    """
    written: List[str] = []
    molecules = 0
    part = 0
    for rows in _fetch_structures(cfg, cfg.fp_chunk_size):
        smiles_by_id = dict(rows)
        # iter_fingerprints wants (id_key, chembl_id, smiles) triples.
        triples = [(cid, cid, smi) for (cid, smi) in rows]
        fps = list(iter_fingerprints(triples, radius=cfg.fp_radius, n_bits=cfg.fp_nbits))
        if not fps:
            continue
        df = pd.DataFrame(
            [(cid, smiles_by_id[cid], fp) for (_k, cid, fp) in fps],
            columns=["chembl_id", "canonical_smiles", "fp"],
        )
        key = cfg.s3.key("fingerprints", f"part-{part:05d}.parquet")
        s3.put_parquet(key, df)
        written.append(key)
        molecules += len(df)
        log.info("Wrote %s fingerprints -> s3://%s/%s", len(df), s3.bucket, key)
        part += 1

    s3.put_json(
        cfg.s3.key("fingerprints", MANIFEST_NAME),
        {
            "n_bits": cfg.fp_nbits,
            "radius": cfg.fp_radius,
            "molecule_count": molecules,
            "parts": written,
            "created_at": datetime.now(timezone.utc).isoformat(),
        },
    )
    log.info(
        "Fingerprint build complete: %s files, %s molecules", len(written), molecules
    )
    return written
