from time import time
from uuid import uuid4

import pytest

from ingestion_lab.aws_clients import guard_resource, resource
from ingestion_lab.config import DOCUMENT_HEADS
from ingestion_lab.dynamodb_ops import ensure_document_heads_table
from ingestion_lab.publication import (
    PublishConflict,
    begin_publish,
    promote_active_version,
    tombstone_document,
    update_active_acl,
)

pytestmark = pytest.mark.integration


def test_publish_is_cas_guarded_by_owner_legal_state_and_tombstone(dynamodb):
    ensure_document_heads_table(dynamodb)
    table = resource("dynamodb").Table(DOCUMENT_HEADS)
    document_id = f"p10-test-{uuid4().hex}"
    now = int(time())
    table.put_item(
        Item={
            "document_id": document_id,
            "latest_sequencer": "A".zfill(128),
            "legally_valid_versions": ["v1", "v2"],
            "tombstone": False,
        }
    )
    try:
        begin_publish(
            table,
            document_id=document_id,
            owner_token="owner-v1",
            now_epoch=now,
            lease_seconds=20,
        )
        promote_active_version(
            table,
            document_id=document_id,
            version_id="v1",
            content_sha256="sha-v1",
            chunk_count=10,
            expected_active_version=None,
            owner_token="owner-v1",
            now_epoch=now + 1,
            allowed_principals=["legal"],
        )

        begin_publish(
            table,
            document_id=document_id,
            owner_token="stale-owner",
            now_epoch=now + 2,
            lease_seconds=1,
        )
        begin_publish(
            table,
            document_id=document_id,
            owner_token="current-owner",
            now_epoch=now + 4,
            lease_seconds=20,
        )
        with pytest.raises(PublishConflict, match="owner/lease obsoleto"):
            promote_active_version(
                table,
                document_id=document_id,
                version_id="v2",
                content_sha256="sha-v2",
                chunk_count=12,
                expected_active_version="v1",
                owner_token="stale-owner",
                now_epoch=now + 5,
            )

        promote_active_version(
            table,
            document_id=document_id,
            version_id="v2",
            content_sha256="sha-v2",
            chunk_count=12,
            expected_active_version="v1",
            owner_token="current-owner",
            now_epoch=now + 5,
        )
        begin_publish(
            table,
            document_id=document_id,
            owner_token="stale-cas",
            now_epoch=now + 6,
            lease_seconds=20,
        )
        with pytest.raises(PublishConflict, match="versión activa cambió"):
            promote_active_version(
                table,
                document_id=document_id,
                version_id="v1",
                content_sha256="sha-v1",
                chunk_count=10,
                expected_active_version="v1",
                owner_token="stale-cas",
                now_epoch=now + 7,
            )

        update_active_acl(
            table,
            document_id=document_id,
            expected_active_version="v2",
            principals=["compliance"],
        )
        with pytest.raises(PublishConflict, match="versión activa cambió"):
            update_active_acl(
                table,
                document_id=document_id,
                expected_active_version="v1",
                principals=["wrong-version"],
            )

        # Delete sequencer is later than A; active version must match expected v2.
        tombstone_document(
            table,
            document_id=document_id,
            expected_active_version="v2",
            delete_version_id="delete-v3",
            delete_sequencer="B",
        )
        with pytest.raises(PublishConflict, match="tombstone"):
            begin_publish(
                table,
                document_id=document_id,
                owner_token="resurrection",
                now_epoch=now + 30,
                lease_seconds=20,
            )
        stored = table.get_item(Key={"document_id": document_id}, ConsistentRead=True)["Item"]
        assert stored["active_version_id"] == "v2"
        assert stored["allowed_principals"] == ["compliance"]
        assert stored["tombstone"] is True
    finally:
        guard_resource(DOCUMENT_HEADS)
        table.delete_item(Key={"document_id": document_id})
