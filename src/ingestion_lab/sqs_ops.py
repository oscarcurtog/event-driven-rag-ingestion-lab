"""Operaciones SQS mínimas para P2."""

import json

from botocore.exceptions import ClientError

from ingestion_lab.aws_clients import guard_resource
from ingestion_lab.config import QUEUE


def ensure_queue(sqs, name: str = QUEUE) -> dict:
    guard_resource(name)
    try:
        response = sqs.get_queue_url(QueueName=name)
        url = response["QueueUrl"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in {
            "QueueDoesNotExist",
            "AWS.SimpleQueueService.NonExistentQueue",
        }:
            raise
        url = sqs.create_queue(
            QueueName=name,
            Attributes={"VisibilityTimeout": "2", "MessageRetentionPeriod": "345600"},
        )["QueueUrl"]
    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn", "All"])["Attributes"]
    return {"QueueName": name, "QueueUrl": url, "QueueArn": attrs["QueueArn"], "Attributes": attrs}


def send_synthetic(sqs, queue_url: str, bucket: str, key: str) -> dict:
    body = {"synthetic": True, "bucket": bucket, "key": key, "event_type": "ObjectCreated:Put"}
    return sqs.send_message(QueueUrl=queue_url, MessageBody=json.dumps(body, sort_keys=True))


def ensure_dlq(sqs) -> dict:
    """Crea o reutiliza la DLQ con retención mayor que la cola principal."""
    from ingestion_lab.config import DLQ, SQS_VISIBILITY_TIMEOUT_SECONDS

    guard_resource(DLQ)
    try:
        url = sqs.get_queue_url(QueueName=DLQ)["QueueUrl"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in {
            "QueueDoesNotExist",
            "AWS.SimpleQueueService.NonExistentQueue",
        }:
            raise
        url = sqs.create_queue(
            QueueName=DLQ,
            Attributes={
                "VisibilityTimeout": str(SQS_VISIBILITY_TIMEOUT_SECONDS),
                "MessageRetentionPeriod": "1209600",
            },
        )["QueueUrl"]
    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn", "All"])["Attributes"]
    sqs.set_queue_attributes(
        QueueUrl=url,
        Attributes={
            "VisibilityTimeout": str(SQS_VISIBILITY_TIMEOUT_SECONDS),
            "MessageRetentionPeriod": "1209600",
        },
    )
    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn", "All"])["Attributes"]
    return {"QueueName": DLQ, "QueueUrl": url, "QueueArn": attrs["QueueArn"], "Attributes": attrs}


def configure_redrive(sqs, *, max_receive_count: int | None = None) -> dict:
    """Vincula la cola principal con su DLQ tras el número de recepciones configurado."""
    from ingestion_lab.config import (
        DLQ_MAX_RECEIVE_COUNT,
        QUEUE,
        SQS_VISIBILITY_TIMEOUT_SECONDS,
    )

    if max_receive_count is None:
        max_receive_count = DLQ_MAX_RECEIVE_COUNT
    if not 1 <= max_receive_count <= 1000:
        raise ValueError("max_receive_count debe estar entre 1 y 1000")

    guard_resource(QUEUE)
    source_url = sqs.get_queue_url(QueueName=QUEUE)["QueueUrl"]
    source_attrs = sqs.get_queue_attributes(QueueUrl=source_url, AttributeNames=["QueueArn"])[
        "Attributes"
    ]
    dlq = ensure_dlq(sqs)
    sqs.set_queue_attributes(
        QueueUrl=source_url,
        Attributes={
            "VisibilityTimeout": str(SQS_VISIBILITY_TIMEOUT_SECONDS),
            "RedrivePolicy": json.dumps(
                {"deadLetterTargetArn": dlq["QueueArn"], "maxReceiveCount": str(max_receive_count)}
            ),
        },
    )
    source_attrs = sqs.get_queue_attributes(
        QueueUrl=source_url, AttributeNames=["QueueArn", "All"]
    )["Attributes"]
    return {"SourceQueueUrl": source_url, "SourceQueueArn": source_attrs["QueueArn"], **dlq}
