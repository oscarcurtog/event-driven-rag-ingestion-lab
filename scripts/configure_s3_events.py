"""Conecta eventos ObjectCreated de incoming/*.pdf con la cola SQS del laboratorio."""

import json
import sys

from ingestion_lab.aws_clients import assert_localstack, client, guard_resource
from ingestion_lab.config import BUCKET, QUEUE
from ingestion_lab.sqs_ops import ensure_queue
from scripts.preflight import main as preflight


def configure(bucket_name: str = BUCKET, queue_name: str = QUEUE) -> int:
    assert_localstack()

    s3 = client("s3")
    sqs = client("sqs")
    queue = ensure_queue(sqs, name=queue_name)
    queue_arn = queue["QueueArn"]
    bucket_arn = f"arn:aws:s3:::{bucket_name}"
    guard_resource(bucket_name)
    guard_resource(queue_name)

    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "AllowS3ObjectCreatedFromLabBucket",
                "Effect": "Allow",
                "Principal": {"Service": "s3.amazonaws.com"},
                "Action": "sqs:SendMessage",
                "Resource": queue_arn,
                "Condition": {
                    "ArnLike": {"aws:SourceArn": bucket_arn},
                    "StringEquals": {"aws:SourceAccount": "000000000000"},
                },
            }
        ],
    }
    sqs.set_queue_attributes(
        QueueUrl=queue["QueueUrl"],
        Attributes={"Policy": json.dumps(policy)},
    )

    s3.put_bucket_notification_configuration(
        Bucket=bucket_name,
        NotificationConfiguration={
            "QueueConfigurations": [
                {
                    "Id": "incoming-pdf-to-lab-queue",
                    "QueueArn": queue_arn,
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
            ],
        },
    )

    print(f"Bucket: {bucket_name} ({bucket_arn})")
    print(f"QueueArn: {queue_arn}")
    print("Evento: s3:ObjectCreated:*")
    print("Filtro: prefix=incoming/; suffix=.pdf")
    return 0


def main() -> int:
    if preflight():
        return 1
    return configure()


if __name__ == "__main__":
    sys.exit(main())
