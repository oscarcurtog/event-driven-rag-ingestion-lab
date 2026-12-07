from uuid import uuid4

import pytest

from ingestion_lab.aws_clients import guard_resource, resource
from ingestion_lab.dynamodb_ops import ensure_embedding_quota_table
from ingestion_lab.mock_embedding import EmbeddingConfig, MockEmbeddingService, MockThrottlingError

pytestmark = pytest.mark.integration


@pytest.fixture
def quota_table(dynamodb):
    name = f"fundamento-lab-p7-test-{uuid4().hex}"
    ensure_embedding_quota_table(dynamodb, name)
    table = resource("dynamodb").Table(name)
    try:
        yield table
    finally:
        guard_resource(name)
        dynamodb.delete_table(TableName=name)


def test_shared_sliding_window_rejects_request_101_without_client_wait(quota_table):
    config = EmbeddingConfig(
        latency_ms=0,
        time_scale=100,
        requests_per_minute=100,
        max_parallel_requests=200,
        requests_per_document=1,
        wait_for_capacity=False,
    )
    first_client = MockEmbeddingService(quota_table, config, sleep=lambda _seconds: None)
    second_client = MockEmbeddingService(quota_table, config, sleep=lambda _seconds: None)

    for index in range(100):
        service = first_client if index % 2 else second_client
        service.embed_document(b"synthetic", f"processing-{index}")

    with pytest.raises(MockThrottlingError):
        second_client.embed_document(b"synthetic", "request-101")

    metrics = first_client.metrics()
    assert metrics["actual_rpm"] == 100
    assert metrics["max_actual_rpm"] == 100
    assert metrics["throttled"] == 1
    assert metrics["total_actual_requests"] == 100


def test_shared_limiter_waits_for_capacity_and_completes(quota_table):
    now = [0]

    def fake_sleep(seconds):
        now[0] += int(seconds * 1000)

    service = MockEmbeddingService(
        quota_table,
        EmbeddingConfig(
            latency_ms=0,
            time_scale=1.0,
            requests_per_minute=1,
            max_parallel_requests=10,
            requests_per_document=1,
            wait_for_capacity=True,
        ),
        clock_ms=lambda: now[0],
        sleep=fake_sleep,
    )

    service.embed_document(b"synthetic", "first")
    service.embed_document(b"synthetic", "second")
    metrics = service.metrics()

    assert metrics["total_actual_requests"] == 2
    assert metrics["throttled"] == 0
    assert metrics["total_idle_ms"] >= 59_999
    assert metrics["in_flight"] == 0


def test_abandoned_in_flight_reservation_expires_after_worker_crash(quota_table):
    now = [10_000]
    service = MockEmbeddingService(
        quota_table,
        EmbeddingConfig(
            latency_ms=0,
            time_scale=1.0,
            requests_per_minute=10,
            max_parallel_requests=1,
            reservation_lease_seconds=1,
            requests_per_document=1,
        ),
        clock_ms=lambda: now[0],
        sleep=lambda _seconds: None,
    )

    _wait_ms, abandoned_reservation = service._reserve_capacity()
    assert service.metrics()["in_flight"] == 1

    # Simula que el worker muere sin ejecutar su finally/release.
    now[0] += 1_001
    assert service.metrics()["in_flight"] == 0
    _wait_ms, replacement = service._reserve_capacity()
    assert replacement != abandoned_reservation
    assert service.metrics()["in_flight"] == 1

    service._release_capacity(0, 0, None, replacement)
    assert service.metrics()["in_flight"] == 0
