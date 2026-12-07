"""Crear solo bucket y cola ausentes, sin eliminar datos."""

import json
import sys

from ingestion_lab.aws_clients import client
from ingestion_lab.config import (
    BUCKET,
    P8_BUCKET,
    P8_DLQ,
    P8_QUEUE,
    P9_BUCKET,
    P9_QUEUE,
    P11_BUCKET,
    P11_DLQ,
    P11_QUEUE,
    P13_BUCKET,
    P13_DLQ,
    P13_QUEUE,
    P14_BUCKET,
    SQS_VISIBILITY_TIMEOUT_SECONDS,
)
from ingestion_lab.dynamodb_ops import (
    ensure_circuit_breaker_table,
    ensure_document_heads_table,
    ensure_embedding_quota_table,
    ensure_index_table,
    ensure_ledger_table,
    ensure_p14_router_table,
)
from ingestion_lab.s3_ops import ensure_bucket
from ingestion_lab.sqs_ops import configure_redrive, ensure_queue
from scripts.preflight import main as preflight


def main() -> int:
    if preflight():
        return 1
    ensure_bucket(client("s3"))
    ensure_queue(client("sqs"))
    queue = configure_redrive(client("sqs"))
    p8 = ensure_p8_resources(client("s3"), client("sqs"))
    ledger = ensure_ledger_table(client("dynamodb"))
    quota = ensure_embedding_quota_table(client("dynamodb"))
    circuit = ensure_circuit_breaker_table(client("dynamodb"))
    heads = ensure_document_heads_table(client("dynamodb"))
    index = ensure_index_table(client("dynamodb"))
    p9_bucket = P9_BUCKET
    ensure_bucket(client("s3"), p9_bucket)
    client("s3").put_bucket_versioning(
        Bucket=p9_bucket, VersioningConfiguration={"Status": "Enabled"}
    )
    p9_queue = ensure_queue(client("sqs"), P9_QUEUE)
    p11 = ensure_p11_resources(client("s3"), client("sqs"))
    p13 = ensure_p13_resources(client("s3"), client("sqs"))
    p14_router = ensure_p14_router_table(client("dynamodb"))
    ensure_bucket(client("s3"), P14_BUCKET)
    client("s3").put_bucket_versioning(
        Bucket=P14_BUCKET, VersioningConfiguration={"Status": "Enabled"}
    )
    print(
        json.dumps(
            {
                "Bucket": BUCKET,
                **queue,
                "Ledger": ledger,
                "EmbeddingQuota": quota,
                "CircuitBreaker": circuit,
                "P8": p8,
                "P9": {
                    "Bucket": p9_bucket,
                    "Versioning": "Enabled",
                    "Queue": p9_queue["QueueName"],
                    "QueueArn": p9_queue["QueueArn"],
                    "DocumentHeads": heads,
                },
                "IndexReceipt": index,
                "P11": p11,
                "P13": p13,
                "P14": {
                    "Bucket": P14_BUCKET,
                    "Versioning": "Enabled",
                    "IndexRouter": p14_router,
                },
            },
            indent=2,
        )
    )
    return 0


def ensure_p11_resources(s3, sqs) -> dict:
    """Infraestructura aislada para el experimento de lotes, sin cargas ni notificaciones."""
    ensure_bucket(s3, P11_BUCKET)
    source = ensure_queue(sqs, P11_QUEUE)
    dead_letter = ensure_queue(sqs, P11_DLQ)
    sqs.set_queue_attributes(
        QueueUrl=dead_letter["QueueUrl"],
        Attributes={"VisibilityTimeout": "30", "MessageRetentionPeriod": "1209600"},
    )
    sqs.set_queue_attributes(
        QueueUrl=source["QueueUrl"],
        Attributes={
            "VisibilityTimeout": str(SQS_VISIBILITY_TIMEOUT_SECONDS),
            "MessageRetentionPeriod": "345600",
            "RedrivePolicy": json.dumps(
                {"deadLetterTargetArn": dead_letter["QueueArn"], "maxReceiveCount": "3"}
            ),
        },
    )
    return {
        "Bucket": P11_BUCKET,
        "Queue": source["QueueName"],
        "QueueUrl": source["QueueUrl"],
        "DLQ": dead_letter["QueueName"],
        "VisibilityTimeout": SQS_VISIBILITY_TIMEOUT_SECONDS,
        "MaxReceiveCount": 3,
    }


def ensure_p13_resources(s3, sqs) -> dict:
    """Infraestructura aislada y vacía para la carga explícita P13."""
    ensure_bucket(s3, P13_BUCKET)
    s3.put_bucket_versioning(Bucket=P13_BUCKET, VersioningConfiguration={"Status": "Enabled"})
    source = ensure_queue(sqs, P13_QUEUE)
    dead_letter = ensure_queue(sqs, P13_DLQ)
    sqs.set_queue_attributes(
        QueueUrl=dead_letter["QueueUrl"],
        Attributes={"VisibilityTimeout": "30", "MessageRetentionPeriod": "1209600"},
    )
    sqs.set_queue_attributes(
        QueueUrl=source["QueueUrl"],
        Attributes={
            "VisibilityTimeout": str(SQS_VISIBILITY_TIMEOUT_SECONDS),
            "MessageRetentionPeriod": "345600",
            "RedrivePolicy": json.dumps(
                {"deadLetterTargetArn": dead_letter["QueueArn"], "maxReceiveCount": "3"}
            ),
        },
    )
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "AllowS3ObjectCreatedFromP13Bucket",
                "Effect": "Allow",
                "Principal": {"Service": "s3.amazonaws.com"},
                "Action": "sqs:SendMessage",
                "Resource": source["QueueArn"],
                "Condition": {
                    "ArnLike": {"aws:SourceArn": f"arn:aws:s3:::{P13_BUCKET}"},
                    "StringEquals": {"aws:SourceAccount": "000000000000"},
                },
            }
        ],
    }
    sqs.set_queue_attributes(QueueUrl=source["QueueUrl"], Attributes={"Policy": json.dumps(policy)})
    s3.put_bucket_notification_configuration(
        Bucket=P13_BUCKET,
        NotificationConfiguration={
            "QueueConfigurations": [
                {
                    "Id": "p13-incoming-pdf-to-queue",
                    "QueueArn": source["QueueArn"],
                    "Events": ["s3:ObjectCreated:*"],
                    "Filter": {
                        "Key": {
                            "FilterRules": [
                                {"Name": "prefix", "Value": "incoming/"},
                                {"Name": "suffix", "Value": ".pdf"},
                            ]
                        }
                    },
                }
            ]
        },
    )
    return {
        "Bucket": P13_BUCKET,
        "Versioning": "Enabled",
        "Queue": source["QueueName"],
        "QueueUrl": source["QueueUrl"],
        "DLQ": dead_letter["QueueName"],
        "DLQUrl": dead_letter["QueueUrl"],
        "MaxReceiveCount": 3,
    }


def ensure_p8_resources(s3, sqs) -> dict:
    """Recrea la infraestructura base aislada de P8 sin configurar ni ejecutar cargas."""
    ensure_bucket(s3, P8_BUCKET)
    source = ensure_queue(sqs, P8_QUEUE)
    dead_letter = ensure_queue(sqs, P8_DLQ)
    sqs.set_queue_attributes(
        QueueUrl=dead_letter["QueueUrl"],
        Attributes={"VisibilityTimeout": "30", "MessageRetentionPeriod": "1209600"},
    )
    sqs.set_queue_attributes(
        QueueUrl=source["QueueUrl"],
        Attributes={
            "VisibilityTimeout": "30",
            "MessageRetentionPeriod": "345600",
            "RedrivePolicy": json.dumps(
                {"deadLetterTargetArn": dead_letter["QueueArn"], "maxReceiveCount": "3"}
            ),
        },
    )
    return {
        "Bucket": P8_BUCKET,
        "Queue": source["QueueName"],
        "QueueUrl": source["QueueUrl"],
        "QueueArn": source["QueueArn"],
        "DLQ": dead_letter["QueueName"],
        "DLQUrl": dead_letter["QueueUrl"],
        "DLQArn": dead_letter["QueueArn"],
        "VisibilityTimeout": 30,
        "MaxReceiveCount": 3,
    }


if __name__ == "__main__":
    sys.exit(main())
