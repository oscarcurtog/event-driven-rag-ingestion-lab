"""Operaciones mínimas S3 de P1, sin estado de negocio."""

import hashlib

from botocore.exceptions import ClientError

from ingestion_lab.aws_clients import guard_resource
from ingestion_lab.config import BUCKET


def ensure_bucket(s3, bucket: str = BUCKET) -> None:
    """Create directo elimina la carrera head/create; no afirma si era nuevo."""
    guard_resource(bucket)
    try:
        s3.create_bucket(Bucket=bucket)
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
            raise
    s3.get_waiter("bucket_exists").wait(Bucket=bucket)


def list_objects(s3, bucket: str = BUCKET, prefix: str = "") -> list[dict]:
    return [
        obj
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
        for obj in page.get("Contents", [])
    ]


def read_object(s3, bucket: str, key: str, **kwargs) -> bytes:
    try:
        response = s3.get_object(Bucket=bucket, Key=key, **kwargs)
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "NoSuchKey":
            raise FileNotFoundError(f"NoSuchKey: Bucket={bucket} Key={key}") from exc
        raise
    with response["Body"] as stream:
        return stream.read()


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()
