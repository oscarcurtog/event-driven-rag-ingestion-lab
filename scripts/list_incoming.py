"""Lista los objetos cuya Key empieza por incoming/."""

import sys

from ingestion_lab.aws_clients import client
from ingestion_lab.config import BUCKET
from scripts.preflight import main as preflight

PREFIX = "incoming/"


def main() -> int:
    if preflight():
        return 1

    s3 = client("s3")
    paginator = s3.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=BUCKET, Prefix=PREFIX)
    objects = [obj for page in pages for obj in page.get("Contents", [])]

    print(f"Bucket: {BUCKET}")
    print(f"Prefijo aplicado: {PREFIX}")
    if not objects:
        print("No hay objetos con ese prefijo.")
        return 0

    for obj in objects:
        print(f"Key: {obj['Key']} | Size: {obj['Size']} bytes")

    return 0


if __name__ == "__main__":
    sys.exit(main())
