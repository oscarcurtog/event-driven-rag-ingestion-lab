"""Reanuda gradualmente el Event Source Mapping SQS→Lambda principal."""

import argparse
import sys
import time

from ingestion_lab.aws_clients import assert_localstack, client, guard_resource
from ingestion_lab.config import QUEUE, SQS_MAX_CONCURRENCY, WORKER
from scripts.preflight import main as preflight


def resume(
    maximum_concurrency: int = 2,
    queue_name: str = QUEUE,
    function_name: str = WORKER,
) -> dict:
    if not 2 <= maximum_concurrency <= SQS_MAX_CONCURRENCY:
        raise ValueError(f"maximum_concurrency debe estar entre 2 y {SQS_MAX_CONCURRENCY}")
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
    lam.update_event_source_mapping(
        UUID=mapping_id,
        Enabled=True,
        ScalingConfig={"MaximumConcurrency": maximum_concurrency},
    )
    deadline = time.time() + 30
    while time.time() < deadline:
        mapping = lam.get_event_source_mapping(UUID=mapping_id)
        if mapping["State"] == "Enabled":
            return {
                "mapping_id": mapping_id,
                "state": mapping["State"],
                "maximum_concurrency": maximum_concurrency,
            }
        time.sleep(0.25)
    raise TimeoutError("El Event Source Mapping no terminó de reanudarse")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--maximum-concurrency",
        type=int,
        default=2,
        help="límite inicial bajo para reanudar gradualmente (2 por defecto)",
    )
    args = parser.parse_args()
    if preflight():
        return 1
    result = resume(args.maximum_concurrency)
    print(
        f"Event Source Mapping={result['mapping_id']} state={result['state']} "
        f"MaximumConcurrency={result['maximum_concurrency']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
