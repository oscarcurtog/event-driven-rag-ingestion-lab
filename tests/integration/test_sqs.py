from uuid import uuid4

import pytest

from ingestion_lab.aws_clients import guard_resource
from ingestion_lab.config import BUCKET, DOCUMENT_KEY
from ingestion_lab.sqs_ops import ensure_queue, send_synthetic

pytestmark = pytest.mark.integration


def test_queue_manual_message_and_explicit_ack(sqs):
    name = f"fundamento-lab-p2-test-{uuid4().hex}"
    queue = ensure_queue(sqs, name)
    try:
        sent = send_synthetic(sqs, queue["QueueUrl"], BUCKET, DOCUMENT_KEY)
        received = sqs.receive_message(
            QueueUrl=queue["QueueUrl"], WaitTimeSeconds=1, VisibilityTimeout=2
        )["Messages"][0]
        assert sent["MessageId"] == received["MessageId"]
        assert '"synthetic": true' in received["Body"]
        sqs.delete_message(QueueUrl=queue["QueueUrl"], ReceiptHandle=received["ReceiptHandle"])
    finally:
        guard_resource(name)
        sqs.delete_queue(QueueUrl=queue["QueueUrl"])
