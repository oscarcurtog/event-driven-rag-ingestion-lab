"""Observa dos invocaciones Lambda automáticas del mismo mensaje fallido."""

import json
import sys
import time
from uuid import uuid4

from ingestion_lab.aws_clients import client, guard_resource
from ingestion_lab.config import BUCKET, QUEUE, WORKER
from ingestion_lab.sqs_ops import ensure_queue
from scripts.preflight import main as preflight

LOG_GROUP = f"/aws/lambda/{WORKER}"


def wait_for_state(lam, mapping_id: str, wanted: str, timeout: int = 20) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        mapping = lam.get_event_source_mapping(UUID=mapping_id)
        if mapping["State"] == wanted:
            return mapping
        time.sleep(1)
    raise TimeoutError(f"El mapping no alcanzó el estado {wanted}")


def failed_invocations(logs, started_ms: int, message_id: str) -> list[dict]:
    events = logs.filter_log_events(
        logGroupName=LOG_GROUP,
        startTime=started_ms - 1000,
        interleaved=True,
    ).get("events", [])
    return [
        event
        for event in events
        if message_id in event.get("message", "")
        and '"status": "processing_failed"' in event.get("message", "")
    ]


def main() -> int:
    if preflight():
        return 1

    lam, sqs, logs = client("lambda"), client("sqs"), client("logs")
    queue = ensure_queue(sqs)
    mapping_list = lam.list_event_source_mappings(FunctionName=WORKER)["EventSourceMappings"]
    if len(mapping_list) != 1 or mapping_list[0]["State"] != "Enabled":
        raise RuntimeError("Se requiere un único Event Source Mapping habilitado")
    mapping_id = mapping_list[0]["UUID"]
    guard_resource(QUEUE)
    guard_resource(WORKER)

    attrs = sqs.get_queue_attributes(
        QueueUrl=queue["QueueUrl"],
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    if (
        attrs.get("ApproximateNumberOfMessages", "0") != "0"
        or attrs.get("ApproximateNumberOfMessagesNotVisible", "0") != "0"
    ):
        raise RuntimeError(f"La cola no está vacía antes de la prueba: {attrs}")

    key = f"incoming/auto-retry-probe-{uuid4().hex}.pdf"
    body = {
        "Records": [
            {
                "eventSource": "aws:s3",
                "eventName": "ObjectCreated:Put",
                "s3": {
                    "bucket": {"name": BUCKET},
                    "object": {"key": key, "eTag": "synthetic-missing-object"},
                },
            }
        ]
    }
    started_ms = int(time.time() * 1000)
    sent = sqs.send_message(QueueUrl=queue["QueueUrl"], MessageBody=json.dumps(body))
    message_id = sent["MessageId"]
    print(f"SQS mensaje de fallo: MessageId={message_id} Key={key}")
    print("Esperando primer fallo y reintento automático (máximo 50 segundos)...")

    seen = []
    deadline = time.time() + 50
    while time.time() < deadline:
        seen = failed_invocations(logs, started_ms, message_id)
        if len(seen) >= 2:
            break
        time.sleep(1)

    for attempt, event in enumerate(seen, 1):
        print(f"LAMBDA FALLÓ #{attempt}: {event['message'].rstrip()}")
    automatic_retry_seen = len(seen) >= 2
    if automatic_retry_seen:
        print(
            f"Mismo MessageId={message_id}; attempt_id distintos="
            f"{json.loads(seen[0]['message'])['attempt_id'] != json.loads(seen[1]['message'])['attempt_id']}"
        )
    else:
        print(f"No apareció una segunda invocación automática; fallos observados={len(seen)}")

    # Pausar evita intentos infinitos sin DLQ y permite inspeccionar el mensaje final.
    lam.update_event_source_mapping(UUID=mapping_id, Enabled=False)
    wait_for_state(lam, mapping_id, "Disabled")
    visibility = int(queue["Attributes"]["VisibilityTimeout"])
    print(f"Mapping pausado; esperando hasta {visibility}s por la visibilidad del último intento.")
    time.sleep(visibility + 2)

    messages = sqs.receive_message(
        QueueUrl=queue["QueueUrl"],
        WaitTimeSeconds=1,
        VisibilityTimeout=2,
        AttributeNames=["ApproximateReceiveCount"],
    ).get("Messages", [])
    match = next((message for message in messages if message["MessageId"] == message_id), None)
    if match is None:
        raise RuntimeError("No se encontró el mensaje de prueba para limpiarlo")
    print(
        f"SQS volvió a entregar MessageId={message_id}; "
        f"ApproximateReceiveCount={match['Attributes']['ApproximateReceiveCount']}"
    )
    sqs.delete_message(QueueUrl=queue["QueueUrl"], ReceiptHandle=match["ReceiptHandle"])
    lam.update_event_source_mapping(UUID=mapping_id, Enabled=True)
    wait_for_state(lam, mapping_id, "Enabled")
    print("Mensaje de prueba borrado; mapping habilitado y cola de prueba limpia.")
    return 0 if automatic_retry_seen else 1


if __name__ == "__main__":
    sys.exit(main())
