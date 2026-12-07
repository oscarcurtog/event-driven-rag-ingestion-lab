"""Reset explícito de la cola SQS del laboratorio; objetos S3 quedan intactos."""

import argparse
import sys

from ingestion_lab.aws_clients import client, guard_resource
from ingestion_lab.config import QUEUE
from scripts.preflight import main as preflight


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="mostrar objetivo sin cambios")
    parser.add_argument(
        "--confirm", action="store_true", help="autorizar borrar la cola del laboratorio"
    )
    args = parser.parse_args()
    guard_resource(QUEUE)
    if preflight():
        return 1
    if args.dry_run:
        print(f"DRY RUN: eliminaría la cola {QUEUE}; no borra objetos S3")
        return 0
    if not args.confirm:
        print("Se requiere --confirm para borrar la cola", file=sys.stderr)
        return 2
    sqs = client("sqs")
    try:
        url = sqs.get_queue_url(QueueName=QUEUE)["QueueUrl"]
    except sqs.exceptions.QueueDoesNotExist:
        print(f"Cola {QUEUE}: ya ausente")
        return 0
    sqs.delete_queue(QueueUrl=url)
    print(f"Cola {QUEUE} eliminada; objetos S3 conservados")
    return 0


if __name__ == "__main__":
    sys.exit(main())
