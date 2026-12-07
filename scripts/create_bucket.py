"""Crear bucket idempotentemente después del preflight."""

import sys

from ingestion_lab.aws_clients import client
from ingestion_lab.config import BUCKET
from ingestion_lab.s3_ops import ensure_bucket
from scripts.preflight import main as preflight


def main() -> int:
    if preflight():
        return 1
    ensure_bucket(client("s3"))
    print(f"Bucket={BUCKET} disponible (creación idempotente)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
