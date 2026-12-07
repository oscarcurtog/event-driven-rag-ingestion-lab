"""Inspecciona o reenvía de forma acotada un mensaje de la DLQ."""

import argparse
import json
import sys
from urllib.parse import unquote_plus

from botocore.exceptions import ClientError

from ingestion_lab.aws_clients import assert_localstack, client
from ingestion_lab.config import BUCKET, DLQ, QUEUE
from scripts.preflight import main as preflight


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true", help="Inspecciona sin reenviar")
    mode.add_argument("--confirm", action="store_true", help="Reenvía un mensaje una sola vez")
    parser.add_argument("--max-messages", type=int, default=1, choices=range(1, 11))
    return parser.parse_args()


def inspect_message(s3, message: dict, *, require_replayable: bool) -> dict:
    body = json.loads(message["Body"])
    record = body["Records"][0]
    bucket = record["s3"]["bucket"]["name"]
    key = unquote_plus(record["s3"]["object"]["key"])
    if bucket != BUCKET or not key.startswith("incoming/") or not key.endswith(".pdf"):
        raise ValueError("Evento fuera del bucket/prefijo/sufijo permitido")

    attrs = message.get("MessageAttributes", {})
    replay_count = int(attrs.get("lab_replay_count", {}).get("StringValue", "0"))
    event_object = record["s3"]["object"]
    expected_etag = event_object.get("eTag") or event_object.get("etag")
    expected_version = event_object.get("versionId")
    replayable, guard_reason = True, ""
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in {"NoSuchKey", "404", "NotFound"}:
            raise
        head = None
        replayable, guard_reason = False, "El objeto de S3 ya no existe"

    if head and expected_version and head.get("VersionId") != expected_version:
        replayable, guard_reason = False, "La versión actual no coincide con el evento"
    elif head and not expected_version and expected_etag:
        if head["ETag"].strip('"') != expected_etag.strip('"'):
            replayable, guard_reason = False, "El objeto cambió desde el evento"
    elif head and not expected_version:
        replayable, guard_reason = False, "El evento no aporta VersionId ni ETag"
    if require_replayable and not replayable:
        raise ValueError(f"Replay bloqueado: {guard_reason}")

    return {
        "bucket": bucket,
        "key": key,
        "event_name": record.get("eventName"),
        "document_id": key,
        "reason": "Consultar logs Lambda por MessageId y Key; la DLQ no guarda el diagnóstico",
        "approximate_receive_count": message.get("Attributes", {}).get(
            "ApproximateReceiveCount", "desconocido"
        ),
        "replay_count": replay_count,
        "replayable": replayable,
        "replay_guard": guard_reason or "Versión/ETag coincide con el objeto actual",
        "version_id": expected_version,
        "etag": expected_etag,
        "timestamp": record.get("eventTime"),
    }


def main() -> int:
    args = parse_args()
    if preflight():
        return 1
    assert_localstack()
    sqs, s3 = client("sqs"), client("s3")
    dlq_url = sqs.get_queue_url(QueueName=DLQ)["QueueUrl"]
    source_url = sqs.get_queue_url(QueueName=QUEUE)["QueueUrl"]
    response = sqs.receive_message(
        QueueUrl=dlq_url,
        MaxNumberOfMessages=args.max_messages,
        WaitTimeSeconds=1,
        VisibilityTimeout=30,
        AttributeNames=["All"],
        MessageAttributeNames=["All"],
    )
    messages = response.get("Messages", [])
    if not messages:
        print("DLQ vacía; no hay mensajes para inspeccionar")
        return 0
    if args.confirm and len(messages) != 1:
        raise RuntimeError("El replay confirmado admite exactamente un mensaje por ejecución")

    for message in messages:
        try:
            details = inspect_message(s3, message, require_replayable=args.confirm)
            if args.confirm and details["replay_count"] >= 1:
                raise ValueError("Mensaje ya reintentado manualmente; replay adicional bloqueado")
            print(json.dumps(details, indent=2, sort_keys=True))
            if args.confirm:
                sqs.send_message(
                    QueueUrl=source_url,
                    MessageBody=message["Body"],
                    MessageAttributes={
                        "lab_replay_count": {
                            "DataType": "Number",
                            "StringValue": str(details["replay_count"] + 1),
                        }
                    },
                )
                sqs.delete_message(QueueUrl=dlq_url, ReceiptHandle=message["ReceiptHandle"])
                print("Reenviado una vez a la cola principal y retirado de la DLQ")
            else:
                sqs.change_message_visibility(
                    QueueUrl=dlq_url, ReceiptHandle=message["ReceiptHandle"], VisibilityTimeout=0
                )
                print("Dry-run: mensaje dejado visible en la DLQ; no se reenvió")
        except Exception:
            if not args.confirm:
                sqs.change_message_visibility(
                    QueueUrl=dlq_url, ReceiptHandle=message["ReceiptHandle"], VisibilityTimeout=0
                )
            raise
    return 0


if __name__ == "__main__":
    sys.exit(main())
