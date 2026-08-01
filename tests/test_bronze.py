"""Tests for the bronze landing layer (mocked S3, no real AWS or ChEMBL)."""
import gzip
import json
from types import SimpleNamespace

import boto3
import pytest

moto = pytest.importorskip("moto")
from moto import mock_aws  # noqa: E402

from src.config import S3Config  # noqa: E402
from src.ingestion.chembl_api import land_bronze  # noqa: E402
from src.s3.client import S3Store  # noqa: E402

BUCKET = "test-bucket"
REGION = "eu-central-1"
PREFIX = "final_task/shengelia_tatia"
LAYOUT = {"bronze": "bronze"}

RECORDS = [
    {"molecule_chembl_id": "CHEMBL1", "molecule_properties": {"alogp": "1.31"}},
    {"molecule_chembl_id": "CHEMBL2", "molecule_properties": None},
]


def _cfg(land_bronze_enabled=True):
    return SimpleNamespace(
        land_bronze=land_bronze_enabled,
        s3=S3Config(bucket=BUCKET, prefix=PREFIX, region=REGION, layout=LAYOUT),
    )


def _store():
    boto3.client("s3", region_name=REGION).create_bucket(
        Bucket=BUCKET,
        CreateBucketConfiguration={"LocationConstraint": REGION},
    )
    return S3Store(bucket=BUCKET, region=REGION)


@mock_aws
def test_lands_raw_records_verbatim():
    """Bronze must preserve the payload exactly, including nulls that the
    silver mappers would coerce away."""
    store = _store()
    land_bronze(_cfg(), store, "molecule", 0, RECORDS)

    key = f"{PREFIX}/bronze/molecule/offset-00000000.jsonl.gz"
    lines = gzip.decompress(store.get_bytes(key)).decode("utf-8").splitlines()
    assert [json.loads(line) for line in lines] == RECORDS


@mock_aws
def test_key_is_derived_from_page_offset():
    store = _store()
    land_bronze(_cfg(), store, "molecule", 0, RECORDS)
    land_bronze(_cfg(), store, "molecule", 1000, RECORDS)
    land_bronze(_cfg(), store, "chembl_id_lookup", 0, RECORDS)

    assert sorted(store.list_keys(f"{PREFIX}/bronze")) == [
        f"{PREFIX}/bronze/chembl_id_lookup/offset-00000000.jsonl.gz",
        f"{PREFIX}/bronze/molecule/offset-00000000.jsonl.gz",
        f"{PREFIX}/bronze/molecule/offset-00001000.jsonl.gz",
    ]


@mock_aws
def test_relanding_a_page_overwrites_byte_identically():
    """A resumed ingest re-lands the page it was interrupted on; that must not
    create duplicates or churn the object."""
    store = _store()
    key = f"{PREFIX}/bronze/molecule/offset-00000000.jsonl.gz"

    land_bronze(_cfg(), store, "molecule", 0, RECORDS)
    first = store.get_bytes(key)
    land_bronze(_cfg(), store, "molecule", 0, RECORDS)

    assert store.list_keys(f"{PREFIX}/bronze") == [key]
    assert store.get_bytes(key) == first


@mock_aws
def test_disabled_writes_nothing():
    store = _store()
    assert land_bronze(_cfg(land_bronze_enabled=False), store, "molecule", 0, RECORDS) is None
    assert store.list_keys(f"{PREFIX}/bronze") == []


def test_no_s3_store_is_a_noop():
    # Unit tests and dry runs pass s3=None; this must not raise.
    assert land_bronze(_cfg(), None, "molecule", 0, RECORDS) is None
