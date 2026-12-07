"""Crea la DLQ y configura el redrive de la cola principal."""

import json
import sys

from ingestion_lab.aws_clients import assert_localstack, client
from ingestion_lab.config import DLQ_MAX_RECEIVE_COUNT
from ingestion_lab.sqs_ops import configure_redrive
from scripts.preflight import main as preflight


def main() -> int:
    if preflight():
        return 1
    assert_localstack()
    result = configure_redrive(client("sqs"), max_receive_count=DLQ_MAX_RECEIVE_COUNT)
    source_attrs = client("sqs").get_queue_attributes(
        QueueUrl=result["SourceQueueUrl"], AttributeNames=["RedrivePolicy"]
    )["Attributes"]
    print(
        json.dumps(
            {
                "SourceQueueArn": result["SourceQueueArn"],
                "DLQName": result["QueueName"],
                "DLQArn": result["QueueArn"],
                "RedrivePolicy": json.loads(source_attrs["RedrivePolicy"]),
                "DLQRetentionSeconds": result["Attributes"]["MessageRetentionPeriod"],
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
