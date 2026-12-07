from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError

from ingestion_lab.aws_clients import guard_resource
from ingestion_lab.s3_ops import ensure_bucket, list_objects, read_object, sha256
from scripts.s3_demo import demo

pytestmark = pytest.mark.integration


def test_s3_identity_demo(s3):
    bucket = f"fundamento-lab-p1-test-{uuid4().hex}"
    versioned_bucket = f"fundamento-lab-p1-version-test-{uuid4().hex}"
    try:
        report = demo(
            bucket_name=bucket,
            versioning_bucket=versioned_bucket,
            key=f"incoming/{uuid4().hex}.pdf",
        )
        assert report["sha256_source"] == report["sha256_download"]
        assert "NoSuchKey" in report["missing"]
        assert report["metadata"] == {"synthetic": "true", "parseable": "false"}
        assert report["main_versioning"] == "Disabled"
        assert report["multipart"]["ETag"].endswith('-2"')
        assert report["multipart"]["ETag"].strip('"') != report["multipart"]["SHA-256"]
    finally:
        _delete_test_bucket(s3, bucket)
        _delete_test_bucket(s3, versioned_bucket)


def _delete_test_bucket(s3, bucket: str) -> None:
    guard_resource(bucket)
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError as exc:
        if exc.response["Error"]["Code"] in {"NoSuchBucket", "404"}:
            return
        raise
    try:
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            objects = [{"Key": item["Key"]} for item in page.get("Contents", [])]
            if objects:
                s3.delete_objects(Bucket=bucket, Delete={"Objects": objects})
        pages = s3.get_paginator("list_object_versions").paginate(Bucket=bucket)
        for page in pages:
            versions = [
                {"Key": item["Key"], "VersionId": item["VersionId"]}
                for item in page.get("Versions", []) + page.get("DeleteMarkers", [])
            ]
            if versions:
                s3.delete_objects(Bucket=bucket, Delete={"Objects": versions})
        s3.delete_bucket(Bucket=bucket)
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in {"NoSuchBucket", "404"}:
            raise


def test_concurrent_creation_and_pagination(s3):
    bucket = f"fundamento-lab-p1-test-{uuid4().hex}"
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(lambda _: ensure_bucket(s3, bucket), range(2)))
        for key in ("probe/a", "probe/b", "elsewhere/c"):
            s3.put_object(Bucket=bucket, Key=key, Body=b"synthetic")
        pages = list(
            s3.get_paginator("list_objects_v2").paginate(
                Bucket=bucket, Prefix="probe/", PaginationConfig={"PageSize": 1}
            )
        )
        assert len(pages) == 2
        assert [obj["Key"] for obj in list_objects(s3, bucket, "probe/")] == ["probe/a", "probe/b"]
        assert sha256(read_object(s3, bucket, "probe/a")) == sha256(b"synthetic")
        ensure_bucket(s3, bucket)
    finally:
        guard_resource(bucket)
        for obj in list_objects(s3, bucket):
            s3.delete_object(Bucket=bucket, Key=obj["Key"])
        s3.delete_bucket(Bucket=bucket)
