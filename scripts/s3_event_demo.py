"""Sube un PDF sintético y muestra el evento S3 recibido por SQS."""

import json
import sys
from urllib.parse import unquote_plus

from ingestion_lab.aws_clients import client
from ingestion_lab.config import BUCKET
from ingestion_lab.sqs_ops import ensure_queue
from scripts.preflight import ROOT
from scripts.preflight import main as preflight

DEMO_KEY = "incoming/event-demo.pdf"


def main() -> int:
    if preflight():
        return 1

    s3 = client("s3")
    sqs = client("sqs")
    queue = ensure_queue(sqs)
    local_file = ROOT / "fixtures/synthetic/documento.pdf"

    s3.upload_file(
        str(local_file),
        BUCKET,
        DEMO_KEY,
        ExtraArgs={"Metadata": {"synthetic": "true", "parseable": "false"}},
    )
    print(f"SUBIDA S3 Bucket={BUCKET} Key={DEMO_KEY}")
    print("Esperando aviso en SQS (máximo 10 segundos)...")

    message = None
    record = None
    for _ in range(3):
        response = sqs.receive_message(
            QueueUrl=queue["QueueUrl"],
            WaitTimeSeconds=10,
            VisibilityTimeout=10,
            AttributeNames=["ApproximateReceiveCount"],
        )
        messages = response.get("Messages", [])
        if not messages:
            continue
        candidate = messages[0]
        body = json.loads(candidate["Body"])
        records = body.get("Records", [])
        if records:
            message = candidate
            record = records[0]
            break
        if body.get("Event") == "s3:TestEvent":
            print("S3 TestEvent de configuración recibido; no es el evento del PDF.")
            sqs.delete_message(QueueUrl=queue["QueueUrl"], ReceiptHandle=candidate["ReceiptHandle"])
            continue
        raise RuntimeError(f"Mensaje SQS inesperado: {body}")

    if message is None or record is None:
        raise RuntimeError("SQS no recibió el evento del objeto dentro de 30 segundos")
    event_bucket = record["s3"]["bucket"]["name"]
    encoded_key = record["s3"]["object"]["key"]
    event_key = unquote_plus(encoded_key)
    print(f"SQS MessageId={message['MessageId']}")
    print(f"Evento={record.get('eventName')}")
    print(f"Bucket del evento={event_bucket}")
    print(f"Key del evento={event_key}")
    print("El cuerpo del mensaje es metadato del evento; el PDF sigue en S3.")

    sqs.delete_message(QueueUrl=queue["QueueUrl"], ReceiptHandle=message["ReceiptHandle"])
    print("Mensaje confirmado mediante delete_message.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
