"""Lista los objetos del bucket y muestra los datos que S3 devuelve."""

import sys

from ingestion_lab.aws_clients import client
from ingestion_lab.config import BUCKET
from scripts.preflight import main as preflight


def main() -> int:
    if preflight():
        return 1

    s3 = client("s3")
    response = s3.list_objects_v2(Bucket=BUCKET)
    objects = response.get("Contents", [])

    if not objects:
        print(f"El bucket {BUCKET} no contiene objetos.")
        return 0

    for obj in objects:
        print(f"Bucket: {BUCKET}")
        print(f"Key: {obj['Key']}")
        print(f"Size: {obj['Size']} bytes")
        print(f"ETag: {obj['ETag']}")
        print(f"LastModified: {obj['LastModified']}")
        print()

    return 0


if __name__ == "__main__":
    sys.exit(main())
