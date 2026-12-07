from uuid import uuid4

import pytest

from ingestion_lab.aws_clients import resource
from ingestion_lab.dynamodb_ops import ensure_document_heads_table
from ingestion_lab.version_order import advance_document_head, is_stale_event

pytestmark = pytest.mark.integration


def test_document_head_advances_and_rejects_late_sequencer(dynamodb):
    ensure_document_heads_table(dynamodb)
    table = resource("dynamodb").Table("fundamento-lab-document-heads")
    document_id = f"test-{uuid4().hex}"
    assert (
        advance_document_head(
            table,
            document_id=document_id,
            key="incoming/test.pdf",
            sequencer="A",
            version_id="v1",
            content_sha256="sha-v1",
            updated_at="2026-12-01T00:00:00+00:00",
        )
        == "ADVANCED"
    )
    assert (
        advance_document_head(
            table,
            document_id=document_id,
            key="incoming/test.pdf",
            sequencer="10",
            version_id="v2",
            content_sha256="sha-v2",
            updated_at="2026-12-01T00:00:01+00:00",
        )
        == "ADVANCED"
    )
    assert is_stale_event(table, document_id=document_id, sequencer="F")
    assert (
        advance_document_head(
            table,
            document_id=document_id,
            key="incoming/test.pdf",
            sequencer="F",
            version_id="v1",
            content_sha256="sha-v1",
            updated_at="2026-12-01T00:00:02+00:00",
        )
        == "UNCHANGED"
    )
    stored = table.get_item(Key={"document_id": document_id}, ConsistentRead=True)["Item"]
    assert stored["latest_version_id"] == "v2"
    assert stored["latest_content_sha256"] == "sha-v2"
