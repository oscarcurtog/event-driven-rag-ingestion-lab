from uuid import uuid4

import pytest

from ingestion_lab.aws_clients import client, resource
from ingestion_lab.dynamodb_ops import ensure_index_table
from ingestion_lab.observability import record_index_receipt


@pytest.mark.integration
def test_index_receipt_is_idempotent_and_conflicts_are_visible():
    name = f"fundamento-lab-index-test-{uuid4().hex[:8]}"
    ensure_index_table(client("dynamodb"), name)
    table = resource("dynamodb").Table(name)
    args = dict(
        processing_id="processing-1",
        document_id="document-1",
        bucket="fundamento-lab-test",
        key="incoming/a.pdf",
        source_revision="etag:abc",
        content_sha256="sha256",
        chunks=2,
        indexed_at="2026-12-05T12:00:00+00:00",
    )
    assert record_index_receipt(table, **args)["created"] is True
    assert record_index_receipt(table, **args)["created"] is False
    with pytest.raises(RuntimeError, match="no coincide"):
        record_index_receipt(table, **{**args, "chunks": 3})
