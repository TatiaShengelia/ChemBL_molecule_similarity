"""Small S3 wrapper for reading/writing the pipeline's objects."""
from __future__ import annotations

import gzip
import io
import json
import logging
from typing import Any, Iterable, Iterator, List

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

log = logging.getLogger(__name__)


class S3Store:
    def __init__(self, bucket: str, region: str | None = None):
        self.bucket = bucket
        self._s3 = boto3.client("s3", region_name=region)

    # --- raw bytes -------------------------------------------------------
    def put_bytes(self, key: str, data: bytes) -> str:
        self._s3.put_object(Bucket=self.bucket, Key=key, Body=data)
        return f"s3://{self.bucket}/{key}"

    def get_bytes(self, key: str) -> bytes:
        obj = self._s3.get_object(Bucket=self.bucket, Key=key)
        return obj["Body"].read()

    def list_keys(self, prefix: str) -> List[str]:
        keys: List[str] = []
        paginator = self._s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            keys.extend(obj["Key"] for obj in page.get("Contents", []))
        return keys

    # --- preflight -------------------------------------------------------
    def preflight(self, marker_key: str) -> str:
        """Verify we can write to, and read back from, our own prefix.

        The first real S3 write in the pipeline happens in ``build_fingerprints``,
        which runs *after* an ingest that can take hours. Without this check a
        typo in ``S3_BUCKET`` would only surface once all that work was already
        done. Raises ``RuntimeError`` naming the actual problem.

        Deliberately does NOT call ``head_bucket`` as the gate. HeadBucket needs
        ``s3:ListBucket`` on the *whole* bucket, which a shared teaching bucket
        typically does not grant to a student scoped to one prefix -- so gating
        on it would reject credentials that can perfectly well run the pipeline.
        We test PutObject + GetObject on our own prefix, which is what the
        pipeline actually requires, and only consult HeadBucket afterwards to
        explain a failure.

        Note the pipeline never creates buckets: the target bucket is provided,
        and auto-creating would turn a typo into a silently-created junk bucket
        instead of a loud failure.
        """
        try:
            self.put_bytes(marker_key, b"preflight ok\n")
            self.get_bytes(marker_key)
        except ClientError as exc:
            raise RuntimeError(self._explain_prefix_failure(exc, marker_key)) from exc

        log.info(
            "S3 preflight OK: s3://%s/%s written and read back",
            self.bucket, marker_key,
        )
        return f"s3://{self.bucket}/{marker_key}"

    def _explain_prefix_failure(self, exc: ClientError, marker_key: str) -> str:
        """Turn a botocore error on our prefix into an actionable message."""
        code = exc.response.get("Error", {}).get("Code", "")
        if code in {"NoSuchBucket", "404"}:
            return (
                f"S3 bucket {self.bucket!r} does not exist. Check S3_BUCKET in "
                f".env; the pipeline never creates buckets."
            )

        # Credential-level failures: nothing to do with the bucket or prefix.
        if code in {"InvalidAccessKeyId", "SignatureDoesNotMatch",
                    "InvalidClientTokenId", "UnrecognizedClientException"}:
            return (
                f"AWS rejected the credentials themselves ({code}) -- this is "
                f"not a bucket or prefix problem. AWS_ACCESS_KEY_ID / "
                f"AWS_SECRET_ACCESS_KEY in .env are wrong, deleted, or belong "
                f"to a different account. Verify with: aws sts get-caller-identity"
            )
        if code in {"ExpiredToken", "TokenRefreshRequired", "RequestExpired"}:
            return (
                f"The AWS credentials have expired ({code}). Request fresh keys "
                f"and update AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY in .env."
            )

        # Distinguish "bucket isn't ours at all" from "prefix isn't writable".
        # head_bucket may itself be denied, which is not conclusive either way.
        bucket_visible: bool | None
        try:
            self._s3.head_bucket(Bucket=self.bucket)
            bucket_visible = True
        except ClientError:
            bucket_visible = None

        detail = (
            "The bucket is visible to these credentials, so the IAM user is "
            "most likely missing s3:PutObject/s3:GetObject on this prefix."
            if bucket_visible
            else "s3:ListBucket on the bucket is also denied, which is normal "
                 "for a shared bucket scoped per student -- so this points at "
                 "the object permissions on your prefix, or the wrong prefix."
        )
        return (
            f"Cannot write and read back s3://{self.bucket}/{marker_key} "
            f"({code or 'AccessDenied'}). {detail} Check S3_PREFIX matches the "
            f"path your IAM policy grants, and that the credentials in .env are "
            f"the ones issued for that bucket."
        )

    # --- json ------------------------------------------------------------
    def put_json(self, key: str, obj: Any) -> str:
        return self.put_bytes(key, json.dumps(obj, indent=2).encode("utf-8"))

    def get_json(self, key: str) -> Any:
        return json.loads(self.get_bytes(key).decode("utf-8"))

    def put_jsonl_gz(self, key: str, records: Iterable[dict]) -> str:
        """Write records as gzipped JSON Lines -- the bronze landing format.

        ``mtime=0`` keeps output byte-identical for identical input, so
        re-landing the same page after a resume does not churn the object.
        """
        buf = io.BytesIO()
        with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0) as gz:
            for record in records:
                gz.write(json.dumps(record, separators=(",", ":")).encode("utf-8"))
                gz.write(b"\n")
        return self.put_bytes(key, buf.getvalue())

    # --- parquet convenience --------------------------------------------
    def put_parquet(self, key: str, df: pd.DataFrame) -> str:
        buf = io.BytesIO()
        df.to_parquet(buf, engine="pyarrow", index=False)
        return self.put_bytes(key, buf.getvalue())

    def put_table(self, key: str, table: pa.Table) -> str:
        """Upload a pyarrow Table directly.

        Used by the similarity step, which builds columns as Arrow arrays to
        avoid materialising millions of Python strings per source molecule.
        """
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        return self.put_bytes(key, buf.getvalue())

    def get_parquet(self, key: str) -> pd.DataFrame:
        # engine is left at "auto" deliberately: pyarrow is a hard dependency
        # (requirements.txt) and fastparquet is not installed, so "auto" always
        # resolves to pyarrow. Naming it explicitly trips a pandas-stubs
        # overload bug that would need a type: ignore, and an ignore that is
        # only correct when the stubs happen to be installed is worse than none.
        return pd.read_parquet(io.BytesIO(self.get_bytes(key)))

    def iter_parquet(self, prefix: str) -> Iterator[pd.DataFrame]:
        for key in self.list_keys(prefix):
            if key.endswith(".parquet"):
                yield self.get_parquet(key)
