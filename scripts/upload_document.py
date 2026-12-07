"""Sube el fixture sintético a S3 y muestra su identidad."""

import sys

from ingestion_lab.aws_clients import client
from ingestion_lab.config import BUCKET, DOCUMENT_KEY
from scripts.preflight import ROOT
from scripts.preflight import main as preflight


def main() -> int:
    if preflight():
        return 1

    local_file = ROOT / "fixtures/synthetic/documento.pdf"
    s3 = client("s3")
    s3.upload_file(
        str(local_file),
        BUCKET,
        DOCUMENT_KEY,
        ExtraArgs={"Metadata": {"synthetic": "true", "parseable": "false"}},
    )

    print(f"Archivo local: {local_file.name}")
    print(f"Bucket: {BUCKET}")
    print(f"Key: {DOCUMENT_KEY}")
    print("Subida completada en LocalStack")
    return 0


if __name__ == "__main__":
    sys.exit(main())
