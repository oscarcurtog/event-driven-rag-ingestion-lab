"""Demuestra cómo S3 conserva varias versiones de una misma Key."""

import sys

from ingestion_lab.aws_clients import client
from ingestion_lab.config import VERSIONING_BUCKET
from ingestion_lab.s3_ops import ensure_bucket
from scripts.preflight import main as preflight

KEY = "demo/mismo-documento.txt"


def main() -> int:
    if preflight():
        return 1

    s3 = client("s3")
    ensure_bucket(s3, VERSIONING_BUCKET)
    s3.put_bucket_versioning(
        Bucket=VERSIONING_BUCKET,
        VersioningConfiguration={"Status": "Enabled"},
    )

    versions = []
    for content in (b"Version 1: primer texto de prueba", b"Version 2: texto actualizado"):
        response = s3.put_object(Bucket=VERSIONING_BUCKET, Key=KEY, Body=content)
        versions.append((response["VersionId"], content))
        print(f"Subida: Key={KEY} VersionId={response['VersionId']}")

    print("\nLectura explícita de cada versión:")
    for version_id, expected_content in versions:
        response = s3.get_object(
            Bucket=VERSIONING_BUCKET,
            Key=KEY,
            VersionId=version_id,
        )
        with response["Body"] as stream:
            actual_content = stream.read()
        print(f"VersionId={version_id} contenido={actual_content.decode()}")
        if actual_content != expected_content:
            raise RuntimeError(f"Los bytes no coinciden para VersionId={version_id}")

    print("Bucket principal fundamento-lab-docs: sin cambios por esta práctica")
    return 0


if __name__ == "__main__":
    sys.exit(main())
