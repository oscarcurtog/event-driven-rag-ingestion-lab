"""Sube un objeto y observa a Lambda procesarlo desde SQS."""

import hashlib
import sys
import time
from uuid import uuid4

from botocore.exceptions import ClientError

from ingestion_lab.aws_clients import client
from ingestion_lab.config import BUCKET, WORKER
from scripts.preflight import ROOT
from scripts.preflight import main as preflight

LOG_GROUP = f"/aws/lambda/{WORKER}"


def main() -> int:
    if preflight():
        return 1

    s3 = client("s3")
    logs = client("logs")
    source = ROOT / "fixtures/synthetic/documento-valido.pdf"
    demo_key = f"incoming/lambda-demo-{uuid4().hex}.pdf"
    key_hash = hashlib.sha256(demo_key.encode()).hexdigest()
    started_ms = int(time.time() * 1000)
    s3.upload_file(
        str(source),
        BUCKET,
        demo_key,
        ExtraArgs={"Metadata": {"synthetic": "true", "parseable": "true"}},
    )
    print(f"SUBIDA S3 Bucket={BUCKET} Key={demo_key}")
    print("Esperando log del procesamiento Lambda (máximo 30 segundos)...")

    matching = []
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            response = logs.filter_log_events(
                logGroupName=LOG_GROUP,
                startTime=started_ms - 1000,
                interleaved=True,
            )
            matching = [
                event
                for event in response.get("events", [])
                if key_hash in event.get("message", "")
                and '"status": "processing_completed"' in event.get("message", "")
            ]
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in {
                "ResourceNotFoundException",
                "ResourceNotFound",
            }:
                raise
        if matching:
            break
        time.sleep(1)

    if not matching:
        print("No se encontró el log de la Key; revisar estado Lambda y Event Source Mapping.")
        return 1

    for entry in matching:
        print(f"LAMBDA LOG: {entry['message'].rstrip()}")

    sqs = client("sqs")
    queue_url = sqs.get_queue_url(QueueName="fundamento-lab-ingestion-queue")["QueueUrl"]
    deadline = time.time() + 10
    counts = {}
    while time.time() < deadline:
        counts = sqs.get_queue_attributes(
            QueueUrl=queue_url,
            AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
        )["Attributes"]
        if (
            counts.get("ApproximateNumberOfMessages", "0") == "0"
            and counts.get("ApproximateNumberOfMessagesNotVisible", "0") == "0"
        ):
            break
        time.sleep(1)
    print(
        f"SQS visible={counts.get('ApproximateNumberOfMessages')} "
        f"in-flight={counts.get('ApproximateNumberOfMessagesNotVisible')}"
    )
    print("Si el handler termina bien, Event Source Mapping confirma el mensaje automáticamente.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
