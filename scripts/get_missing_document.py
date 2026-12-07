"""Demuestra cómo gestionar una Key que no existe en S3."""

import sys

from botocore.exceptions import ClientError

from ingestion_lab.aws_clients import client
from ingestion_lab.config import BUCKET
from scripts.preflight import main as preflight

MISSING_KEY = "incoming/no-existe.pdf"


def main() -> int:
    if preflight():
        return 1

    s3 = client("s3")
    try:
        s3.get_object(Bucket=BUCKET, Key=MISSING_KEY)
    except ClientError as exc:
        error_code = exc.response["Error"]["Code"]
        if error_code in {"NoSuchKey", "404", "NotFound"}:
            print(f"Objeto no encontrado: Bucket={BUCKET} Key={MISSING_KEY}")
            print(f"Código devuelto por S3: {error_code}")
            print("No se considera procesado; no existe estado COMPLETED en esta fase.")
            return 0
        raise

    print(f"ERROR: S3 encontró inesperadamente {MISSING_KEY}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
