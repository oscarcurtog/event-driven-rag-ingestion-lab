from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest

from ingestion_lab.aws_clients import guard_resource, resource
from ingestion_lab.dynamodb_ops import ensure_ledger_table
from ingestion_lab.ledger import StaleOwnerError, acquire_lock, mark_completed

pytestmark = pytest.mark.integration


@pytest.fixture
def ledger_table(dynamodb):
    name = f"fundamento-lab-p6-test-{uuid4().hex}"
    ensure_ledger_table(dynamodb, name)
    table = resource("dynamodb").Table(name)
    try:
        yield table
    finally:
        guard_resource(name)
        dynamodb.delete_table(TableName=name)


def metadata(suffix):
    return {
        "document_id": f"doc-{suffix}",
        "bucket": "fundamento-lab-docs",
        "key": f"incoming/{suffix}.pdf",
        "source_revision": "etag:abc123",
        "identity_basis": "etag_fallback",
        "pipeline_version": "emb-v1",
    }


def test_twenty_concurrent_workers_get_one_lease_and_completed_is_idempotent(ledger_table):
    processing_id = uuid4().hex

    def contender(index):
        return acquire_lock(
            ledger_table,
            processing_id=processing_id,
            owner_token=f"owner-{index}",
            lease_seconds=20,
            now_epoch=1_900_000_000,
            metadata=metadata(processing_id),
        )

    with ThreadPoolExecutor(max_workers=20) as pool:
        outcomes = list(pool.map(contender, range(20)))
    acquired = [item for item in outcomes if item["state"] == "ACQUIRED"]

    assert len(acquired) == 1
    assert sum(item["state"] == "IN_PROGRESS" for item in outcomes) == 19
    owner = acquired[0]["item"]["owner_token"]
    completed = mark_completed(
        ledger_table,
        processing_id=processing_id,
        owner_token=owner,
        content_sha256="a" * 64,
        now_epoch=1_900_000_001,
    )
    duplicate = acquire_lock(
        ledger_table,
        processing_id=processing_id,
        owner_token="duplicate",
        lease_seconds=20,
        now_epoch=1_900_000_002,
        metadata=metadata(processing_id),
    )

    assert completed["status"] == "COMPLETED"
    assert completed["attempt_count_app"] == 1
    assert duplicate["state"] == "COMPLETED"


def test_expired_lease_can_be_recovered_but_old_owner_cannot_commit(ledger_table):
    processing_id = uuid4().hex
    first = acquire_lock(
        ledger_table,
        processing_id=processing_id,
        owner_token="owner-a",
        lease_seconds=5,
        now_epoch=1_900_000_000,
        metadata=metadata(processing_id),
    )
    recovered = acquire_lock(
        ledger_table,
        processing_id=processing_id,
        owner_token="owner-b",
        lease_seconds=5,
        now_epoch=1_900_000_006,
        metadata=metadata(processing_id),
    )

    assert first["state"] == "ACQUIRED"
    assert recovered["state"] == "ACQUIRED"
    with pytest.raises(StaleOwnerError):
        mark_completed(
            ledger_table,
            processing_id=processing_id,
            owner_token="owner-a",
            content_sha256="b" * 64,
            now_epoch=1_900_000_007,
        )
    final = mark_completed(
        ledger_table,
        processing_id=processing_id,
        owner_token="owner-b",
        content_sha256="c" * 64,
        now_epoch=1_900_000_008,
    )

    assert final["status"] == "COMPLETED"
    assert final["owner_token"] == "owner-b"
    assert final["attempt_count_app"] == 2
