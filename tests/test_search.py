"""End-to-end tests for the similarity step against a mocked S3 (no DB, no AWS)."""
from types import SimpleNamespace

import boto3
import pandas as pd
import pytest

moto = pytest.importorskip("moto")
from moto import mock_aws  # noqa: E402

from src.config import S3Config  # noqa: E402
from src.fingerprints.build import MANIFEST_NAME  # noqa: E402
from src.fingerprints.morgan import fingerprint_from_smiles, fingerprint_to_bytes  # noqa: E402
from src.s3.client import S3Store  # noqa: E402
from src.similarity.search import (  # noqa: E402
    _read_explicit_ids,
    _warn_stale_full_tables,
    run_similarity_search,
)

BUCKET = "test-bucket"
REGION = "eu-central-1"
PREFIX = "final_task/shengelia_tatia"

MOLECULES = {
    "CHEMBL1": "CC(=O)OC1=CC=CC=C1C(=O)O",       # aspirin
    "CHEMBL2": "CC(=O)NC1=CC=C(O)C=C1",          # paracetamol
    "CHEMBL3": "CCO",                            # ethanol
    "CHEMBL4": "CC(C)CC1=CC=C(C=C1)C(C)C(=O)O",  # ibuprofen
    "CHEMBL5": "C1=CC=CC=C1",                    # benzene
}

LAYOUT = {
    "fingerprints": "fingerprints",
    "similarity_full": "similarity/full",
    "similarity_top": "similarity/top10",
    "sources": "sources",
}


def _cfg(source_ids_path=None, top_n=3):
    return SimpleNamespace(
        fp_nbits=2048,
        scoring_chunk_size=2,  # force multi-chunk scoring in the test
        score_precision=6,
        top_n=top_n,
        chosen_molecule_limit=100,
        source_ids_path=source_ids_path,
        silver_schema="silver",
        dwh=None,
        s3=S3Config(bucket=BUCKET, prefix=PREFIX, region=REGION, layout=LAYOUT),
    )


def _fingerprint_frame(molecules):
    return pd.DataFrame(
        [
            (cid, smiles, fingerprint_to_bytes(fingerprint_from_smiles(smiles)))
            for cid, smiles in molecules.items()
        ],
        columns=["chembl_id", "canonical_smiles", "fp"],
    )


def _make_bucket_with_fingerprints():
    boto3.client("s3", region_name=REGION).create_bucket(
        Bucket=BUCKET,
        CreateBucketConfiguration={"LocationConstraint": REGION},
    )
    store = S3Store(bucket=BUCKET, region=REGION)
    key = f"{PREFIX}/fingerprints/part-00000.parquet"
    store.put_parquet(key, _fingerprint_frame(MOLECULES))
    store.put_json(
        f"{PREFIX}/fingerprints/{MANIFEST_NAME}",
        {
            "n_bits": 2048,
            "radius": 2,
            "molecule_count": len(MOLECULES),
            "parts": [key],
            "created_at": "2026-01-01T00:00:00+00:00",
        },
    )
    return store


@mock_aws
def test_run_similarity_search_writes_all_expected_objects(tmp_path):
    store = _make_bucket_with_fingerprints()
    ids_file = tmp_path / "sources.txt"
    ids_file.write_text("CHEMBL1\nCHEMBL3\n", encoding="utf-8")

    top_df = run_similarity_search(_cfg(str(ids_file)), store)

    # Requirement 4: one full similarity table per source molecule.
    for cid in ("CHEMBL1", "CHEMBL3"):
        full = store.get_parquet(f"{PREFIX}/similarity/full/{cid}.parquet")
        assert len(full) == len(MOLECULES)  # scored against the whole corpus
        assert set(full["source_chembl_id"]) == {cid}
        self_score = full.loc[full["target_chembl_id"] == cid, "tanimoto_score"]
        assert self_score.iloc[0] == pytest.approx(1.0)

    # Requirement 5: top-N per source, self excluded.
    assert len(top_df) == 2 * 3
    assert set(top_df["source_chembl_id"]) == {"CHEMBL1", "CHEMBL3"}
    for cid, group in top_df.groupby("source_chembl_id"):
        assert cid not in set(group["target_chembl_id"])
        assert list(group["tanimoto_score"]) == sorted(
            group["tanimoto_score"], reverse=True
        )

    # The chosen source list is persisted so a run is auditable.
    sources = store.get_parquet(f"{PREFIX}/sources/source_molecules.parquet")
    assert sources["chembl_id"].tolist() == ["CHEMBL1", "CHEMBL3"]

    # And the combined top-N file the loader reads.
    saved = store.get_parquet(f"{PREFIX}/similarity/top10/top10.parquet")
    assert list(saved.columns) == [
        "source_chembl_id",
        "target_chembl_id",
        "tanimoto_score",
        "has_duplicates_of_last_largest_score",
    ]


@mock_aws
def test_unknown_source_is_skipped_not_fatal(tmp_path):
    store = _make_bucket_with_fingerprints()
    ids_file = tmp_path / "sources.txt"
    ids_file.write_text("CHEMBL1\nCHEMBL_NOT_INGESTED\n", encoding="utf-8")

    top_df = run_similarity_search(_cfg(str(ids_file)), store)
    assert set(top_df["source_chembl_id"]) == {"CHEMBL1"}


@mock_aws
def test_missing_fingerprints_raises_actionable_error(tmp_path):
    boto3.client("s3", region_name=REGION).create_bucket(
        Bucket=BUCKET,
        CreateBucketConfiguration={"LocationConstraint": REGION},
    )
    store = S3Store(bucket=BUCKET, region=REGION)
    ids_file = tmp_path / "sources.txt"
    ids_file.write_text("CHEMBL1\n", encoding="utf-8")

    with pytest.raises(ValueError, match="build_fingerprints"):
        run_similarity_search(_cfg(str(ids_file)), store)


@mock_aws
def test_stale_part_files_are_ignored(tmp_path):
    """Gap 1: parts left over from an earlier, larger run must not leak into the
    corpus. The manifest, not a prefix listing, decides what gets loaded."""
    store = _make_bucket_with_fingerprints()
    # A leftover part from a previous run, absent from the manifest.
    store.put_parquet(
        f"{PREFIX}/fingerprints/part-00001.parquet",
        _fingerprint_frame({"CHEMBL_STALE": "CCCC"}),
    )
    ids_file = tmp_path / "sources.txt"
    ids_file.write_text("CHEMBL1\n", encoding="utf-8")

    run_similarity_search(_cfg(str(ids_file)), store)

    full = store.get_parquet(f"{PREFIX}/similarity/full/CHEMBL1.parquet")
    assert len(full) == len(MOLECULES)  # not len(MOLECULES) + 1
    assert "CHEMBL_STALE" not in set(full["target_chembl_id"])


@mock_aws
def test_changed_nbits_fails_loudly(tmp_path):
    """Silently reshaping fingerprints of a different width would corrupt the
    corpus, so a mismatch must raise."""
    store = _make_bucket_with_fingerprints()
    ids_file = tmp_path / "sources.txt"
    ids_file.write_text("CHEMBL1\n", encoding="utf-8")

    cfg = _cfg(str(ids_file))
    cfg.fp_nbits = 1024  # fingerprints in S3 were built at 2048

    with pytest.raises(ValueError, match="n_bits"):
        run_similarity_search(cfg, store)


@mock_aws
def test_stale_full_similarity_files_are_reported(tmp_path):
    """Gap 2: files keyed by a source molecule that is no longer searched are
    inert, but must not pass unnoticed."""
    store = _make_bucket_with_fingerprints()
    store.put_parquet(
        f"{PREFIX}/similarity/full/CHEMBL_OLD_SOURCE.parquet",
        pd.DataFrame({"x": [1]}),
    )

    stale = _warn_stale_full_tables(_cfg(), store, ["CHEMBL1"])
    assert stale == [f"{PREFIX}/similarity/full/CHEMBL_OLD_SOURCE.parquet"]


@mock_aws
def test_no_stale_report_when_sources_unchanged(tmp_path):
    store = _make_bucket_with_fingerprints()
    store.put_parquet(
        f"{PREFIX}/similarity/full/CHEMBL1.parquet", pd.DataFrame({"x": [1]})
    )
    assert _warn_stale_full_tables(_cfg(), store, ["CHEMBL1"]) == []


def test_read_explicit_ids_supports_txt_csv_and_parquet(tmp_path):
    expected = ["CHEMBL1", "CHEMBL2"]

    txt = tmp_path / "ids.txt"
    txt.write_text("CHEMBL1\n\nCHEMBL2\n", encoding="utf-8")  # blank lines ignored
    assert _read_explicit_ids(str(txt), _cfg()) == expected

    csv = tmp_path / "ids.csv"
    pd.DataFrame({"chembl_id": expected}).to_csv(csv, index=False)
    assert _read_explicit_ids(str(csv), _cfg()) == expected

    parquet = tmp_path / "ids.parquet"
    pd.DataFrame({"chembl_id": expected}).to_parquet(parquet, index=False)
    assert _read_explicit_ids(str(parquet), _cfg()) == expected
