"""Sube explícitamente un manifest sintético al endpoint LocalStack validado."""

import argparse
import hashlib
import json
import sys
from pathlib import Path

from ingestion_lab.aws_clients import assert_localstack, client, guard_resource
from scripts.preflight import main as preflight


def upload_manifest(s3, bucket: str, manifest: list[dict]) -> list[dict]:
    guard_resource(bucket)
    uploaded = []
    for item in manifest:
        body = Path(item["filename"]).read_bytes()
        actual_hash = hashlib.sha256(body).hexdigest()
        if actual_hash != item["sha256"]:
            raise ValueError(f"SHA-256 local no coincide para {item['document_id']}")
        response = s3.put_object(
            Bucket=bucket,
            Key=item["bucket_key"],
            Body=body,
            ContentType="application/pdf",
            Metadata={"synthetic": "true", "sha256": actual_hash},
        )
        uploaded.append({**item, "etag": response["ETag"].strip('"')})
    return uploaded


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    args = parser.parse_args()
    if preflight():
        return 1
    try:
        identity = assert_localstack()
        if identity["Account"] != "000000000000":
            raise RuntimeError("Cuenta LocalStack inesperada")
        manifest = json.loads(args.manifest.read_text())
        uploaded = upload_manifest(client("s3"), args.bucket, manifest)
    except Exception as exc:
        print(f"ERROR upload_docs: {type(exc).__name__}", file=sys.stderr)
        return 1
    print(f"Subidos={len(uploaded)} Bucket={args.bucket}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
