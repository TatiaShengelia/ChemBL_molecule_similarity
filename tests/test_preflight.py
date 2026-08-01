"""Tests for the S3 preflight check (mocked S3, no real AWS)."""
import boto3
import pytest
from botocore.exceptions import ClientError

moto = pytest.importorskip("moto")
from moto import mock_aws  # noqa: E402

from src.s3.client import S3Store  # noqa: E402

BUCKET = "test-bucket"
REGION = "eu-central-1"
MARKER = "final_task/shengelia_tatia/_preflight.txt"


def _make_bucket():
    boto3.client("s3", region_name=REGION).create_bucket(
        Bucket=BUCKET,
        CreateBucketConfiguration={"LocationConstraint": REGION},
    )


@mock_aws
def test_preflight_succeeds_and_writes_marker():
    _make_bucket()
    store = S3Store(bucket=BUCKET, region=REGION)

    assert store.preflight(MARKER).endswith(MARKER)
    assert store.get_bytes(MARKER) == b"preflight ok\n"


@mock_aws
def test_preflight_reports_missing_bucket_clearly():
    """The whole point is failing fast with a message that names the cause."""
    store = S3Store(bucket="no-such-bucket-here", region=REGION)

    with pytest.raises(RuntimeError, match="does not exist"):
        store.preflight(MARKER)


@mock_aws
def test_preflight_passes_when_listbucket_is_denied():
    """A student policy scoped to one prefix grants object access but not
    s3:ListBucket on the bucket, so HeadBucket 403s. The pipeline does not need
    HeadBucket, so the preflight must not gate on it."""
    _make_bucket()
    store = S3Store(bucket=BUCKET, region=REGION)

    def _denied(**_kwargs):
        raise ClientError(
            {"Error": {"Code": "403", "Message": "Forbidden"},
             "ResponseMetadata": {"HTTPStatusCode": 403}},
            "HeadBucket",
        )

    store._s3.head_bucket = _denied

    assert store.preflight(MARKER).endswith(MARKER)


@mock_aws
def test_preflight_verifies_read_back_not_just_write():
    """get_parquet is used downstream, so GetObject must be proven too."""
    _make_bucket()
    store = S3Store(bucket=BUCKET, region=REGION)

    def _denied(**_kwargs):
        raise ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "Denied"}}, "GetObject"
        )

    store._s3.get_object = _denied

    with pytest.raises(RuntimeError, match="Cannot write and read back"):
        store.preflight(MARKER)


@mock_aws
def test_preflight_is_idempotent():
    _make_bucket()
    store = S3Store(bucket=BUCKET, region=REGION)

    store.preflight(MARKER)
    store.preflight(MARKER)  # re-running a DAG must not fail here
    assert store.list_keys(MARKER) == [MARKER]


@mock_aws
def test_preflight_never_creates_the_bucket():
    """A typo in S3_BUCKET must fail loudly, not silently create a junk bucket."""
    store = S3Store(bucket="typo-bucket", region=REGION)
    with pytest.raises(RuntimeError):
        store.preflight(MARKER)

    buckets = boto3.client("s3", region_name=REGION).list_buckets()["Buckets"]
    assert [b["Name"] for b in buckets] == []
