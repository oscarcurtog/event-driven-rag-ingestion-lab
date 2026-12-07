"""Pausa el Event Source Mapping SQS→Lambda del consumidor principal."""

import sys
import time

from ingestion_lab.aws_clients import assert_localstack, client, guard_resource
from ingestion_lab.config import QUEUE, WORKER
from scripts.preflight import main as preflight


def pause(queue_name: str = QUEUE, function_name: str = WORKER) -> dict:
    assert_localstack()
    sqs, lam = client("sqs"), client("lambda")
    queue_url = sqs.get_queue_url(QueueName=queue_name)["QueueUrl"]
    guard_resource(queue_name)
    queue_arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])[
        "Attributes"
    ]["QueueArn"]
    mappings = lam.list_event_source_mappings(EventSourceArn=queue_arn, FunctionName=function_name)[
        "EventSourceMappings"
    ]
    if len(mappings) != 1:
        raise RuntimeError(f"Se esperaba un mapping principal; encontrados={len(mappings)}")
    mapping_id = mappings[0]["UUID"]
    lam.update_event_source_mapping(UUID=mapping_id, Enabled=False)
    deadline = time.time() + 30
    while time.time() < deadline:
        mapping = lam.get_event_source_mapping(UUID=mapping_id)
        if mapping["State"] == "Disabled":
            return {"mapping_id": mapping_id, "state": mapping["State"]}
        time.sleep(0.25)
    raise TimeoutError("El Event Source Mapping no terminó de pausarse")


def main() -> int:
    if preflight():
        return 1
    result = pause()
    print(f"Event Source Mapping={result['mapping_id']} state={result['state']}")
    print(
        "No se reciben mensajes nuevos por este mapping; invocaciones ya iniciadas pueden terminar."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
