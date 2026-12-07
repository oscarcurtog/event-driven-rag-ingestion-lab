"""Demo P1 reproducible: objeto, errores, versión y multipart; sin carga."""

import json
import sys

from ingestion_lab.aws_clients import client, guard_resource
from ingestion_lab.config import BUCKET, DOCUMENT_KEY, VERSIONING_BUCKET
from ingestion_lab.s3_ops import ensure_bucket, list_objects, read_object, sha256
from scripts.preflight import ROOT
from scripts.preflight import main as preflight


def demo(
    *,
    bucket_name: str = BUCKET,
    versioning_bucket: str = VERSIONING_BUCKET,
    key: str = DOCUMENT_KEY,
) -> dict:
    s3 = client("s3")
    ensure_bucket(s3, bucket_name)
    # Observación explícita: no podemos inferir nuevo/existente de HTTP 200.
    recreated = s3.create_bucket(Bucket=bucket_name)
    source = ROOT / "fixtures/synthetic/documento.pdf"
    original = source.read_bytes()
    s3.upload_file(
        str(source),
        bucket_name,
        key,
        ExtraArgs={"Metadata": {"synthetic": "true", "parseable": "false"}},
    )
    downloaded = read_object(s3, bucket_name, key)
    assert original == downloaded
    report = {
        "Bucket": bucket_name,
        "Filename": source.name,
        "Key": key,
        "sha256_source": sha256(original),
        "sha256_download": sha256(downloaded),
        "recreate_status": recreated["ResponseMetadata"]["HTTPStatusCode"],
        "objects": list_objects(s3, bucket=bucket_name, prefix="incoming/"),
        "metadata": s3.head_object(Bucket=bucket_name, Key=key)["Metadata"],
        "main_versioning": s3.get_bucket_versioning(Bucket=bucket_name).get("Status", "Disabled"),
    }
    try:
        read_object(s3, bucket_name, "missing/not-present.pdf")
    except FileNotFoundError as exc:
        report["missing"] = str(exc)
    else:
        raise AssertionError("La key del fallo deliberado debe estar ausente")

    other_region = client("s3", region="eu-west-1")
    report["FT-010"] = {
        "client_region": other_region.meta.region_name,
        "bucket_location": other_region.get_bucket_location(Bucket=BUCKET)["LocationConstraint"],
        "head_status": other_region.head_bucket(Bucket=bucket_name)["ResponseMetadata"][
            "HTTPStatusCode"
        ],
    }

    ensure_bucket(s3, versioning_bucket)
    s3.put_bucket_versioning(
        Bucket=versioning_bucket, VersioningConfiguration={"Status": "Enabled"}
    )
    versions = []
    for content in (b"SYNTHETIC version 1", b"SYNTHETIC version 2"):
        response = s3.put_object(Bucket=versioning_bucket, Key=key, Body=content)
        version = response["VersionId"]
        actual = read_object(s3, versioning_bucket, key, VersionId=version)
        assert actual == content
        versions.append({"VersionId": version, "ETag": response["ETag"], "SHA-256": sha256(actual)})
    assert versions[0]["VersionId"] != versions[1]["VersionId"]
    report["versions"] = {"Bucket": versioning_bucket, "Key": key, "items": versions}

    # Dos partes: primera de 5 MiB, última pequeña; un único objeto sintético.
    key = "multipart/synthetic.bin"
    parts = [b"A" * (5 * 1024 * 1024), b"SYNTHETIC END"]
    upload = s3.create_multipart_upload(Bucket=bucket_name, Key=key)["UploadId"]
    try:
        completed_parts = []
        for number, data in enumerate(parts, 1):
            result = s3.upload_part(
                Bucket=bucket_name, Key=key, UploadId=upload, PartNumber=number, Body=data
            )
            completed_parts.append({"ETag": result["ETag"], "PartNumber": number})
        result = s3.complete_multipart_upload(
            Bucket=bucket_name,
            Key=key,
            UploadId=upload,
            MultipartUpload={"Parts": completed_parts},
        )
    except Exception:
        guard_resource(bucket_name)
        s3.abort_multipart_upload(Bucket=bucket_name, Key=key, UploadId=upload)
        raise
    content = read_object(s3, bucket_name, key)
    assert content == b"".join(parts)
    report["multipart"] = {
        "Bucket": bucket_name,
        "Key": key,
        "Size": len(content),
        "ETag": result["ETag"],
        "SHA-256": sha256(content),
    }
    return report


def main() -> int:
    if preflight():
        return 1
    report = demo()
    print(json.dumps(report, indent=2, default=str, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
