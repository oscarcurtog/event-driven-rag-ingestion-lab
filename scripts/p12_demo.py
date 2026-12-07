"""Práctica P12 aislada: crea discrepancias pequeñas y muestra cómo se detectan."""

import json
import sys
from uuid import uuid4

from ingestion_lab.aws_clients import client, guard_resource, resource
from ingestion_lab.config import INDEX, LEDGER
from ingestion_lab.observability import dashboard_state
from ingestion_lab.reconciliation import reconcile
from ingestion_lab.s3_ops import ensure_bucket
from scripts.preflight import main as preflight
from scripts.reconcile import _scan


def main() -> int:
    if preflight():
        return 1
    run_id = uuid4().hex[:8]
    bucket = f"fundamento-lab-p12-{run_id}"
    guard_resource(bucket)
    s3 = client("s3")
    ensure_bucket(s3, bucket)
    ddb = resource("dynamodb")
    ledger_table, index_table = ddb.Table(LEDGER), ddb.Table(INDEX)
    examples = [
        ("indexed.pdf", "COMPLETED", True),
        ("completed-without-index.pdf", "COMPLETED", False),
        ("retryable.pdf", "RETRYABLE", False),
        ("no-ledger.pdf", None, False),
    ]
    source, seeded_ids = [], []
    for key, status, has_index in examples:
        uploaded = s3.put_object(
            Bucket=bucket, Key=f"incoming/{key}", Body=b"%PDF-1.4\nP12 synthetic\n"
        )
        source_revision = "etag:" + uploaded["ETag"].strip('"')
        processing_id = f"p12-{run_id}-{key}"
        source.append(
            {"bucket": bucket, "key": f"incoming/{key}", "etag": uploaded["ETag"].strip('"')}
        )
        if status:
            ledger_table.put_item(
                Item={
                    "processing_id": processing_id,
                    "document_id": f"doc-{key}",
                    "bucket": bucket,
                    "key": f"incoming/{key}",
                    "source_revision": source_revision,
                    "status": status,
                    "updated_at": "2026-12-05T12:00:00+00:00",
                }
            )
            seeded_ids.append(processing_id)
            if has_index:
                index_table.put_item(
                    Item={
                        "processing_id": processing_id,
                        "document_id": f"doc-{key}",
                        "bucket": bucket,
                        "key": f"incoming/{key}",
                        "source_revision": "demo-v1",
                        "content_sha256": "synthetic",
                        "chunk_count": 1,
                        "indexed_at": "2026-12-05T12:00:00+00:00",
                    }
                )
    ledger_rows = [row for row in _scan(ledger_table) if row.get("bucket") == bucket]
    index_rows = [row for row in _scan(index_table) if row.get("bucket") == bucket]
    actual = reconcile(source, ledger_rows, index_rows)

    # Acceptance AC-11 is represented as a small synthetic snapshot, not a 1,000-doc load.
    counterexample = dashboard_state(
        visible=0,
        in_flight=0,
        oldest_age_seconds=0,
        dlq_visible=200,
        completed=800,
        indexed=800,
        lambda_errors=0,
    )
    counterexample["scenario"] = "SYNTHETIC_AC11: 1,000 unique docs; 800 indexed; 200 in DLQ"
    print(
        json.dumps(
            {
                "demo_bucket": bucket,
                "seeded_documents": len(source),
                "reconciliation_observed_in_localstack": actual,
                "ac11_counterexample_snapshot": counterexample,
                "note": "El escenario AC-11 es un snapshot sintético; no se cargaron 1.000 objetos.",
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0 if actual["status"] == "INCOMPLETE" and counterexample["status"] == "INCOMPLETE" else 1


if __name__ == "__main__":
    sys.exit(main())
