"""Inyecta un NoSuchKey y observa que Lambda falla sin confirmar el mensaje."""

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


def main() -> int:
    if preflight():
        return 1

    lam = client("lambda")
    sqs = client("sqs")
    logs = client("logs")
    queue = ensure_queue(sqs)
    mappings = lam.list_event_source_mappings(FunctionName=WORKER)["EventSourceMappings"]
    if len(mappings) != 1 or mappings[0]["State"] != "Enabled":
        raise RuntimeError("Se requiere un único Event Source Mapping habilitado")
    mapping_id = mappings[0]["UUID"]
    guard_resource(QUEUE)
    guard_resource(WORKER)

    key = f"incoming/failure-probe-{uuid4().hex}.pdf"
    event_body = {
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
    sent = sqs.send_message(QueueUrl=queue["QueueUrl"], MessageBody=json.dumps(event_body))
    message_id = sent["MessageId"]
    started_ms = int(time.time() * 1000)
    print(f"FAILURE INJECTION MessageId={message_id} Bucket={BUCKET} Key={key}")
    print("La Key no existe en S3: el handler debe registrar NoSuchKey y relanzar la excepción.")

    failure_logs = []
    deadline = time.time() + 20
    while time.time() < deadline:
        response = logs.filter_log_events(
            logGroupName=LOG_GROUP,
            startTime=started_ms - 1000,
            interleaved=True,
        )
        failure_logs = [
            entry
            for entry in response.get("events", [])
            if message_id in entry.get("message", "")
            and '"status": "processing_failed"' in entry.get("message", "")
        ]
        if failure_logs:
            break
        time.sleep(1)
    if not failure_logs:
        raise RuntimeError("No se encontró el log de fallo correlacionado con MessageId")
    for entry in failure_logs:
        print(f"LAMBDA FAILURE LOG: {entry['message'].rstrip()}")

    # Pausa el consumidor para observar la visibilidad sin que otra invocación lo recoja.
    lam.update_event_source_mapping(UUID=mapping_id, Enabled=False)
    wait_for_state(lam, mapping_id, "Disabled")
    print("Event Source Mapping pausado tras observar el fallo; el mensaje no fue borrado.")
    visibility = int(queue["Attributes"]["VisibilityTimeout"])
    print(f"Esperando VisibilityTimeout={visibility}s para que SQS vuelva a mostrar el mensaje...")
    time.sleep(visibility + 2)

    response = sqs.receive_message(
        QueueUrl=queue["QueueUrl"],
        WaitTimeSeconds=1,
        VisibilityTimeout=2,
        AttributeNames=["ApproximateReceiveCount"],
    )
    messages = response.get("Messages", [])
    match = next((msg for msg in messages if msg["MessageId"] == message_id), None)
    if match is None:
        raise RuntimeError("El mensaje fallido no reapareció en SQS")
    count = match["Attributes"]["ApproximateReceiveCount"]
    print(f"REDELIVERY MessageId={message_id} ApproximateReceiveCount={count}")
    print("SQS lo ocultó al recibirlo de nuevo; esta lectura manual confirma la reentrega.")

    # Limpia el único mensaje inyectado y reactiva el mapping.
    sqs.delete_message(QueueUrl=queue["QueueUrl"], ReceiptHandle=match["ReceiptHandle"])
    lam.update_event_source_mapping(UUID=mapping_id, Enabled=True)
    wait_for_state(lam, mapping_id, "Enabled")
    print("Mensaje de prueba eliminado con su ReceiptHandle; Event Source Mapping reactivado.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
