"""Lee el objeto de S3 y compara sus bytes con el archivo local."""

import hashlib
import sys

from ingestion_lab.aws_clients import client
from ingestion_lab.config import BUCKET, DOCUMENT_KEY
from scripts.preflight import ROOT
from scripts.preflight import main as preflight


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def main() -> int:
    if preflight():
        return 1

    local_file = ROOT / "fixtures/synthetic/documento.pdf"
    s3 = client("s3")

    response = s3.get_object(Bucket=BUCKET, Key=DOCUMENT_KEY)
    with response["Body"] as stream:
        downloaded = stream.read()

    original = local_file.read_bytes()
    print(f"Bucket: {BUCKET}")
    print(f"Key: {DOCUMENT_KEY}")
    print(f"Bytes recibidos: {len(downloaded)}")
    print(f"SHA-256 local: {sha256(original)}")
    print(f"SHA-256 S3:    {sha256(downloaded)}")
    print(f"Contenido idéntico: {original == downloaded}")

    return 0 if original == downloaded else 1


if __name__ == "__main__":
    sys.exit(main())
