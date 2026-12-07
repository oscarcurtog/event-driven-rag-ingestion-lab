"""Demuestra envío, recepción, visibilidad, reentrega y ACK explícito."""

import json
import sys
import time

from ingestion_lab.aws_clients import client
from ingestion_lab.config import BUCKET, DOCUMENT_KEY
from ingestion_lab.sqs_ops import ensure_queue
from scripts.preflight import main as preflight


def main() -> int:
    if preflight():
        return 1
    sqs = client("sqs")
    queue = ensure_queue(sqs)
    url = queue["QueueUrl"]
    sent = sqs.send_message(
        QueueUrl=url,
        MessageBody=json.dumps(
            {
                "synthetic": True,
                "bucket": BUCKET,
                "key": DOCUMENT_KEY,
                "event_type": "ObjectCreated:Put",
            },
            sort_keys=True,
        ),
    )
    print(f"SEND QueueName={queue['QueueName']} QueueUrl={url} QueueArn={queue['QueueArn']}")
    print(f"SEND MessageId={sent['MessageId']} Body={{synthetic,bucket,key,event_type}}")

    first = sqs.receive_message(
        QueueUrl=url,
        WaitTimeSeconds=1,
        VisibilityTimeout=2,
        AttributeNames=["ApproximateReceiveCount"],
    )["Messages"][0]
    print(f"RECEIVE #1 MessageId={first['MessageId']} ReceiptHandle={first['ReceiptHandle']}")
    print(f"BODY #1 {first['Body']}")
    hidden = sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1)
    print(f"DURING_VISIBILITY messages={len(hidden.get('Messages', []))} (esperado 0)")

    time.sleep(3)
    second = sqs.receive_message(
        QueueUrl=url, WaitTimeSeconds=1, AttributeNames=["ApproximateReceiveCount"]
    )["Messages"][0]
    count = second["Attributes"]["ApproximateReceiveCount"]
    print(f"REDELIVERY MessageId={second['MessageId']} receive_count={count} ")
    print(f"RECEIPT_HANDLE_NUEVO={second['ReceiptHandle'] != first['ReceiptHandle']}")
    if second["MessageId"] != first["MessageId"] or count != "2":
        raise RuntimeError("No se observó la reentrega esperada en esta emulación")

    sqs.delete_message(QueueUrl=url, ReceiptHandle=second["ReceiptHandle"])
    remaining = sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1)
    print(f"DELETE con ReceiptHandle #2; mensajes restantes={len(remaining.get('Messages', []))}")
    if remaining.get("Messages"):
        raise RuntimeError("El mensaje sigue en cola después de confirmar #2")
    print("ACK=delete_message explícito; la cola guarda metadatos, el PDF permanece en S3")
    print(
        f"MessageRetentionPeriod={queue['Attributes']['MessageRetentionPeriod']}s "
        "(4 días; observado, expiración no esperada en esta práctica)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
