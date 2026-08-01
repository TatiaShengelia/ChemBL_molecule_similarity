"""S3Store tests using moto's mock S3 (no real AWS)."""
import boto3
import pandas as pd
import pytest

moto = pytest.importorskip("moto")
from moto import mock_aws  # noqa: E402

from src.s3.client import S3Store  # noqa: E402

BUCKET = "test-bucket"


@mock_aws
def test_put_and_get_parquet_round_trip():
    boto3.client("s3", region_name="eu-central-1").create_bucket(
        Bucket=BUCKET,
        CreateBucketConfiguration={"LocationConstraint": "eu-central-1"},
    )
    store = S3Store(bucket=BUCKET, region="eu-central-1")
    df = pd.DataFrame({"chembl_id": ["A", "B"], "fp": [b"\x00", b"\x01"]})

    store.put_parquet("final_task/shengelia_tatia/fingerprints/part-0.parquet", df)
    keys = store.list_keys("final_task/shengelia_tatia/fingerprints")
    assert keys == ["final_task/shengelia_tatia/fingerprints/part-0.parquet"]

    back = store.get_parquet(keys[0])
    pd.testing.assert_frame_equal(back, df)


@mock_aws
def test_iter_parquet_yields_all_parts():
    boto3.client("s3", region_name="eu-central-1").create_bucket(
        Bucket=BUCKET,
        CreateBucketConfiguration={"LocationConstraint": "eu-central-1"},
    )
    store = S3Store(bucket=BUCKET, region="eu-central-1")
    for i in range(3):
        store.put_parquet(f"pfx/part-{i}.parquet", pd.DataFrame({"x": [i]}))
    frames = list(store.iter_parquet("pfx"))
    assert len(frames) == 3
