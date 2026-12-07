"""Informe de solo lectura que cruza S3, ledger, recibos mock y colas."""

import hashlib
import json
import os
import sys
import time
from datetime import datetime, timezone

from botocore.exceptions import ClientError

from ingestion_lab.aws_clients import client, resource
from ingestion_lab.config import (
    BUCKET,
    DLQ,
    EMBEDDING_QUOTA_TABLE,
    INCOMING_PREFIX,
    INDEX,
    LEDGER,
    QUEUE,
)
from ingestion_lab.observability import dashboard_state
from ingestion_lab.reconciliation import reconcile
from scripts.preflight import main as preflight


def _scan(table) -> list[dict]:
    rows = []
    response = table.scan()
    rows.extend(response.get("Items", []))
    while response.get("LastEvaluatedKey"):
        response = table.scan(ExclusiveStartKey=response["LastEvaluatedKey"])
        rows.extend(response.get("Items", []))
    return rows


def collect(bucket: str = BUCKET, prefix: str = INCOMING_PREFIX) -> dict:
    s3, sqs = client("s3"), client("sqs")
    ddb = resource("dynamodb")
    source_objects = [
        {"bucket": bucket, "key": item["Key"], "etag": item.get("ETag", "").strip('"')}
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
        for item in page.get("Contents", [])
        if item["Key"].lower().endswith(".pdf")
    ]
    ledger_rows = [row for row in _scan(ddb.Table(LEDGER)) if row.get("bucket") == bucket]
    index_rows = [row for row in _scan(ddb.Table(INDEX)) if row.get("bucket") == bucket]
    reconciliation = reconcile(source_objects, ledger_rows, index_rows)

    def compact_reconciliation(result: dict) -> dict:
        compact = dict(result)
        for field in ("missing_ledger", "completed_without_index", "source_revision_mismatch"):
            values = compact[field]
            compact[field] = {
                "count": len(values),
                "sample_key_sha256": [
                    hashlib.sha256(value.encode("utf-8")).hexdigest() for value in values[:10]
                ],
            }
        compact["not_completed"] = {
            "count": len(result["not_completed"]),
            "sample": [
                {
                    "key_sha256": hashlib.sha256(item["key"].encode("utf-8")).hexdigest(),
                    "status": item.get("status"),
                }
                for item in result["not_completed"][:10]
            ],
        }
        compact["orphan_index_receipts"] = {
            "count": len(result["orphan_index_receipts"]),
            "sample": result["orphan_index_receipts"][:10],
        }
        return compact

    def elapsed_seconds(start: str | None, end: str | None) -> int | None:
        if not start or not end:
            return None
        first = datetime.fromisoformat(start.replace("Z", "+00:00"))
        last = datetime.fromisoformat(end.replace("Z", "+00:00"))
        if first.tzinfo is None:
            first = first.replace(tzinfo=timezone.utc)
        if last.tzinfo is None:
            last = last.replace(tzinfo=timezone.utc)
        return max(0, int((last - first).total_seconds()))

    def queue_metrics(name: str) -> dict:
        url = sqs.get_queue_url(QueueName=name)["QueueUrl"]
        attrs = sqs.get_queue_attributes(
            QueueUrl=url,
            AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
        )["Attributes"]
        try:
            age_attrs = sqs.get_queue_attributes(
                QueueUrl=url, AttributeNames=["ApproximateAgeOfOldestMessage"]
            )["Attributes"]
            value = age_attrs.get("ApproximateAgeOfOldestMessage")
            oldest_age = int(value) if value is not None else None
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") != "InvalidAttributeName":
                raise
            oldest_age = None
        return {
            "visible": int(attrs.get("ApproximateNumberOfMessages", 0)),
            "in_flight": int(attrs.get("ApproximateNumberOfMessagesNotVisible", 0)),
            "oldest_age_seconds": oldest_age,
        }

    main_queue, dead_letter = queue_metrics(QUEUE), queue_metrics(DLQ)
    completed_rows = [row for row in ledger_rows if row.get("status") == "COMPLETED"]
    receipt_ids = {row.get("processing_id") for row in index_rows}
    completed = len({row.get("document_id") for row in completed_rows})
    indexed = len(
        {
            row.get("document_id")
            for row in completed_rows
            if row.get("processing_id") in receipt_ids
        }
    )
    failed = len(
        {
            row.get("document_id")
            for row in ledger_rows
            if row.get("status") in {"RETRYABLE", "FAILED_PERMANENT"}
        }
    )
    lags = [
        lag
        for row in completed_rows
        if (lag := elapsed_seconds(row.get("created_at"), row.get("completed_at"))) is not None
    ]
    failure_hotspots: dict[str, int] = {}
    for row in ledger_rows:
        if row.get("status") in {"RETRYABLE", "FAILED_PERMANENT"}:
            prefix = row.get("key", "").split("/", 1)[0] or "/"
            failure_hotspots[prefix] = failure_hotspots.get(prefix, 0) + 1
    quota_rows = _scan(ddb.Table(EMBEDDING_QUOTA_TABLE))
    quota = next((row for row in quota_rows if row.get("scope") == "global"), {})
    latency_samples = sorted(int(value) for value in quota.get("latency_samples_ms", []))
    simulated_now_ms = int(
        time.time() * 1000 / float(os.environ.get("LAB_EMBEDDING_TIME_SCALE", "0.05"))
    )
    active_reservations = sum(
        int(item.get("expires_at_ms", 0)) > simulated_now_ms
        for item in quota.get("in_flight_requests", [])
    )

    def percentile(values: list[int], fraction: float) -> int | None:
        if not values:
            return None
        index = max(0, min(len(values) - 1, int((len(values) - 1) * fraction + 0.5)))
        return values[index]

    dashboard = dashboard_state(
        visible=main_queue["visible"],
        in_flight=main_queue["in_flight"],
        oldest_age_seconds=main_queue["oldest_age_seconds"],
        dlq_visible=dead_letter["visible"],
        completed=completed,
        indexed=indexed,
        failed=failed,
        indexing_lag_seconds=max(lags) if lags else None,
    )
    return {
        "scope": {"bucket": bucket, "prefix": prefix},
        "dashboard": dashboard,
        "reconciliation": compact_reconciliation(reconciliation),
        "indexing_lag": {
            "max_seconds": max(lags) if lags else None,
            "sample_count": len(lags),
            "definition": "created_at del primer intento hasta completed_at; máximo observado",
        },
        "failure_hotspots_by_key_prefix": dict(sorted(failure_hotspots.items())),
        "embedding_mock_metrics": {
            "total_requests": int(quota.get("total_actual_requests", 0)),
            "max_requests_in_simulated_minute": int(quota.get("max_actual_rpm", 0)),
            "throttled": int(quota.get("throttled", 0)),
            "latency_p50_ms": percentile(latency_samples, 0.50),
            "latency_p95_ms": percentile(latency_samples, 0.95),
            "latency_sample_count": len(latency_samples),
            "in_flight_reservations": active_reservations,
        },
        "business_metric_coverage": {
            "discovered_unique": len({row.get("document_id") for row in ledger_rows}),
            "completed_unique": completed,
            "indexed_unique_with_receipt": indexed,
            "failed_unique": failed,
            "active_unique": "NOT_COLLECTED: current heads table is a sequencer watermark, not an active-index registry",
            "skipped_duplicate": "NOT_COLLECTED: duplicate acknowledgements are logged, not durably counted",
            "deleted": "NOT_COLLECTED: tombstones live in the P10 mock index, outside the worker ledger",
            "freshness_lag": "NOT_COLLECTED: index receipts have timestamps but the source inventory has no durable event time",
        },
        "metrics_source": {
            "sqs": "Approximate SQS counts; oldest-age metric is null if LocalStack rejects the attribute",
            "ledger_and_index_receipts": "Exact DynamoDB scan at observation time",
            "lambda_metrics": "NOT_COLLECTED: LocalStack Lambda metrics are not represented as AWS CloudWatch metrics here",
        },
    }


def main() -> int:
    if preflight():
        return 1
    try:
        report = collect()
    except Exception as exc:
        print(f"ERROR reconcile: {type(exc).__name__}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
