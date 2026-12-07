"""Comprueba que objetos fuera del filtro no generan avisos S3→SQS."""

import sys
from uuid import uuid4

from ingestion_lab.aws_clients import client
from ingestion_lab.config import BUCKET
from ingestion_lab.sqs_ops import ensure_queue
from scripts.preflight import ROOT
from scripts.preflight import main as preflight

CASES = (
    ("incoming/no-trigger-{}.txt", "prefijo correcto, sufijo incorrecto"),
    ("processed/no-trigger-{}.pdf", "sufijo correcto, prefijo incorrecto"),
)


def main() -> int:
    if preflight():
        return 1

    s3 = client("s3")
    sqs = client("sqs")
    queue = ensure_queue(sqs)
    source = ROOT / "fixtures/synthetic/documento.pdf"
    created_keys = []

    try:
        for key_template, explanation in CASES:
            key = key_template.format(uuid4().hex)
            created_keys.append(key)
            s3.upload_file(str(source), BUCKET, key)
            print(f"SUBIDA Bucket={BUCKET} Key={key} ({explanation})")

            response = sqs.receive_message(
                QueueUrl=queue["QueueUrl"],
                WaitTimeSeconds=2,
                VisibilityTimeout=2,
            )
            messages = response.get("Messages", [])
            if messages:
                print(f"FALLO: llegó un mensaje inesperado: {messages[0]['Body']}")
                return 1
            print("Resultado: no llegó ningún evento (filtro correcto).")

        return 0
    finally:
        for key in created_keys:
            s3.delete_object(Bucket=BUCKET, Key=key)
        print("Objetos de prueba eliminados; el objeto PDF original se conserva.")


if __name__ == "__main__":
    sys.exit(main())
