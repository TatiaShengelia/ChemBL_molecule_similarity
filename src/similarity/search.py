"""Pipeline step: read fingerprints from S3, compute Tanimoto similarity for the
chosen source molecules against the whole corpus, persist full tables + top-N.
"""
from __future__ import annotations

import io
import logging
from pathlib import Path
from typing import List, Sequence, Tuple
from urllib.parse import urlparse

import numpy as np
import pandas as pd
import pyarrow as pa
from botocore.exceptions import ClientError

from src.config import AppConfig
from src.db import fetch_all
from src.fingerprints.build import MANIFEST_NAME
from src.s3.client import S3Store
from src.similarity.tanimoto import bulk_tanimoto, popcounts, select_top_n

log = logging.getLogger(__name__)


def _read_manifest(cfg: AppConfig, s3: S3Store) -> dict:
    """Load the fingerprint manifest, or explain how to produce it."""
    key = cfg.s3.key("fingerprints", MANIFEST_NAME)
    try:
        manifest = s3.get_json(key)
    except ClientError as exc:
        raise ValueError(
            f"No fingerprint manifest at s3://{s3.bucket}/{key}. Run "
            f"build_fingerprints first (if these fingerprints predate the "
            f"manifest, re-run that task to regenerate them)."
        ) from exc

    if manifest.get("n_bits") != cfg.fp_nbits:
        raise ValueError(
            f"Fingerprints in S3 were built with n_bits={manifest.get('n_bits')} "
            f"but FP_NBITS is now {cfg.fp_nbits}. Re-run build_fingerprints; "
            f"mixing widths would corrupt the corpus matrix."
        )
    if not manifest.get("parts"):
        raise ValueError(
            f"Fingerprint manifest at s3://{s3.bucket}/{key} lists no parts; "
            f"run build_fingerprints first."
        )
    return manifest


def _load_corpus(
    cfg: AppConfig, s3: S3Store
) -> Tuple[List[str], np.ndarray, np.ndarray]:
    """Load every fingerprint from S3 into a packed uint8 matrix.

    Reads only the part files named in the manifest -- never the whole prefix --
    so leftover parts from an earlier, larger run cannot leak into the corpus.

    Returns (chembl_ids, matrix, row_popcounts). The matrix is
    (n_molecules, n_bits/8) -- ~614 MB for the full ChEMBL corpus at 2048 bits,
    versus ~2-3 GB if the same fingerprints were kept as RDKit objects.
    """
    manifest = _read_manifest(cfg, s3)
    n_bytes = cfg.fp_nbits // 8
    ids: List[str] = []
    blocks: List[np.ndarray] = []

    for key in manifest["parts"]:
        df = s3.get_parquet(key)
        ids.extend(df["chembl_id"].tolist())
        # Concatenating the raw bytes and reshaping is far cheaper than building
        # one array per row.
        packed = b"".join(df["fp"].tolist())
        blocks.append(np.frombuffer(packed, dtype=np.uint8).reshape(-1, n_bytes))

    matrix = np.concatenate(blocks, axis=0)
    del blocks
    log.info(
        "Loaded corpus: %s fingerprints from %s manifest parts, matrix %s",
        len(ids), len(manifest["parts"]), matrix.shape,
    )
    return ids, matrix, popcounts(matrix, cfg.scoring_chunk_size)


def _read_explicit_ids(path: str, cfg: AppConfig) -> List[str]:
    """Read an explicit source-molecule list from a local path or s3:// URI.

    Accepts .parquet / .csv (a ``chembl_id`` column) or plain text (one id per
    line).
    """
    if path.startswith("s3://"):
        parsed = urlparse(path)
        raw = S3Store(bucket=parsed.netloc, region=cfg.s3.region).get_bytes(
            parsed.path.lstrip("/")
        )
        source: io.BytesIO | str = io.BytesIO(raw)
    else:
        raw = Path(path).read_bytes()
        source = path

    suffix = Path(urlparse(path).path).suffix.lower()
    if suffix == ".parquet":
        return [str(value) for value in pd.read_parquet(source)["chembl_id"]]
    if suffix == ".csv":
        return [str(value) for value in pd.read_csv(source)["chembl_id"]]
    return [line.strip() for line in raw.decode("utf-8").splitlines() if line.strip()]


def _choose_sources(cfg: AppConfig) -> List[str]:
    """Pick the source molecules to search for.

    The task leaves the choice of the 100 molecules to us, so the default is a
    *deterministic pseudo-random sample*: ``ORDER BY md5(chembl_id)`` spreads
    the picks across the whole corpus while staying byte-for-byte reproducible
    across runs. Ordering by chembl_id instead would sort lexicographically
    (CHEMBL1, CHEMBL10, CHEMBL100, ...) and return only the oldest, smallest
    molecules in the database -- a biased and much less interesting sample.

    Set ``SOURCE_IDS_PATH`` to a .txt/.csv/.parquet file (local or s3://) to
    search an explicit list instead.
    """
    if cfg.source_ids_path:
        ids = _read_explicit_ids(cfg.source_ids_path, cfg)
        log.info("Using %s explicit source molecules from %s", len(ids), cfg.source_ids_path)
        return ids

    sql = f"""
        SELECT cs.chembl_id
        FROM {cfg.silver_schema}.compound_structures cs
        WHERE cs.canonical_smiles IS NOT NULL
        ORDER BY md5(cs.chembl_id)
        LIMIT %s
    """
    return [r[0] for r in fetch_all(cfg.dwh, sql, (cfg.chosen_molecule_limit,))]


def _upload_full_table(
    cfg: AppConfig,
    s3: S3Store,
    src_id: str,
    scores: np.ndarray,
    targets: pa.Array,
    zero_codes: np.ndarray,
) -> None:
    """Requirement 4: the full similarity table for one source molecule.

    Built as Arrow columns rather than a DataFrame: ``targets`` is created once
    and reused for all sources, and the constant source column is stored
    dictionary-encoded, so writing 100 files of 2.4M rows does not allocate
    hundreds of millions of Python strings.
    """
    table = pa.table(
        {
            "source_chembl_id": pa.DictionaryArray.from_arrays(
                pa.array(zero_codes), pa.array([src_id], type=pa.string())
            ),
            "target_chembl_id": targets,
            "tanimoto_score": pa.array(scores),
        }
    )
    s3.put_table(cfg.s3.key("similarity_full", f"{src_id}.parquet"), table)


def _upload_source_list(cfg: AppConfig, s3: S3Store, sources: Sequence[str]) -> None:
    """Persist the chosen source molecules so a run is auditable/reproducible."""
    s3.put_parquet(
        cfg.s3.key("sources", "source_molecules.parquet"),
        pd.DataFrame({"chembl_id": list(sources)}),
    )


def _warn_stale_full_tables(
    cfg: AppConfig, s3: S3Store, sources: Sequence[str]
) -> List[str]:
    """Report full-similarity files left over from a previous set of sources.

    These files are keyed by source molecule, so changing the chosen set leaves
    the old ones behind. Nothing reads them -- the loader only consumes
    top10.parquet -- but they cost storage and mislead anyone inspecting the
    bucket. They are reported rather than deleted because the documented IAM
    policy grants only Get/Put/List, not s3:DeleteObject.
    """
    expected = {cfg.s3.key("similarity_full", f"{cid}.parquet") for cid in sources}
    try:
        listed = s3.list_keys(cfg.s3.key("similarity_full"))
    except ClientError as exc:
        # Listing needs s3:ListBucket, which a prefix-scoped student policy may
        # not grant. This check is a nicety -- never fail the run over it.
        log.warning("Cannot list %s to check for stale files: %s",
                    cfg.s3.key("similarity_full"), exc)
        return []
    existing = {key for key in listed if key.endswith(".parquet")}
    stale = sorted(existing - expected)
    if stale:
        log.warning(
            "%s full-similarity file(s) under %s belong to source molecules that "
            "are not part of this run (left over from a previous source set). "
            "They are ignored downstream; delete them manually if unwanted. "
            "Examples: %s",
            len(stale), cfg.s3.key("similarity_full"), stale[:5],
        )
    return stale


def run_similarity_search(cfg: AppConfig, s3: S3Store) -> pd.DataFrame:
    """For each chosen source molecule:
      * compute the full similarity table vs the corpus and upload it (req. 4)
      * select the top-N with the boundary-tie flag (req. 5)
    Returns the combined top-N DataFrame (also uploaded as one Parquet file).
    """
    ids, matrix, corpus_popcounts = _load_corpus(cfg, s3)
    id_to_idx = {cid: i for i, cid in enumerate(ids)}
    sources = _choose_sources(cfg)
    _upload_source_list(cfg, s3, sources)

    # Reused across every source molecule (see _upload_full_table).
    targets = pa.array(ids, type=pa.string())
    zero_codes = np.zeros(len(ids), dtype=np.int32)

    top_rows: List[dict] = []
    for n_done, src_id in enumerate(sources, start=1):
        idx = id_to_idx.get(src_id)
        if idx is None:
            log.warning("Source %s has no fingerprint; skipping", src_id)
            continue

        scores = bulk_tanimoto(
            matrix[idx], matrix, corpus_popcounts, cfg.scoring_chunk_size
        )
        rounded = np.round(scores, cfg.score_precision).astype(np.float32)
        _upload_full_table(cfg, s3, src_id, rounded, targets, zero_codes)

        # Requirement 5: top-N with duplicate-of-last-largest-score flag.
        for row in select_top_n(
            ids,
            scores,
            top_n=cfg.top_n,
            exclude_index=idx,
            precision=cfg.score_precision,
        ):
            row["source_chembl_id"] = src_id
            top_rows.append(row)

        if n_done % 10 == 0 or n_done == len(sources):
            log.info("Scored %s/%s source molecules", n_done, len(sources))

    _warn_stale_full_tables(cfg, s3, sources)

    top_df = pd.DataFrame(
        top_rows,
        columns=[
            "source_chembl_id",
            "target_chembl_id",
            "tanimoto_score",
            "has_duplicates_of_last_largest_score",
        ],
    )
    s3.put_parquet(cfg.s3.key("similarity_top", "top10.parquet"), top_df)
    log.info("Top-%s search complete: %s rows", cfg.top_n, len(top_df))
    return top_df
