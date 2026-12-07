import pytest

from ingestion_lab.mock_embedding import (
    EmbeddingConfig,
    InvalidEmbeddingResponseError,
    MockBadRequestError,
    MockEmbeddingService,
    MockRequestTimeoutError,
    MockServiceUnavailableError,
    MockThrottlingError,
    _vector,
)


class MemoryTable:
    """DynamoDB mínimo para probar el simulador sin servicios externos."""

    def __init__(self):
        self.item = None

    def get_item(self, **_kwargs):
        return {"Item": dict(self.item)} if self.item else {}

    def put_item(
        self,
        *,
        Item,
        ConditionExpression,
        ExpressionAttributeValues=None,
        **_kwargs,
    ):
        if ConditionExpression == "attribute_not_exists(#scope)":
            if self.item is not None:
                raise RuntimeError("conditional conflict")
        else:
            expected = ExpressionAttributeValues[":expected"]
            if self.item is None or self.item["revision"] != expected:
                raise RuntimeError("conditional conflict")
        self.item = dict(Item)


def test_mock_vector_is_deterministic_and_explicitly_nonsemantic():
    first = _vector(b"synthetic chunk")
    second = _vector(b"synthetic chunk")

    assert first == second
    assert len(first) == 8
    assert all(-1 <= value <= 1 for value in first)


@pytest.mark.parametrize(
    ("mode", "exception", "status", "retryable"),
    [
        ("429", MockThrottlingError, 429, True),
        ("503", MockServiceUnavailableError, 503, True),
        ("timeout", MockRequestTimeoutError, 504, True),
        ("400", MockBadRequestError, 400, False),
    ],
)
def test_injected_failures_are_seeded_and_classified(mode, exception, status, retryable):
    config = EmbeddingConfig(
        latency_ms=0,
        failure_rate=1,
        failure_mode=mode,
        time_scale=0.01,
    )
    service = MockEmbeddingService(MemoryTable(), config, sleep=lambda _seconds: None)

    with pytest.raises(exception) as error:
        service.embed_document(b"pdf", "same-processing-id")

    assert error.value.status_code == status
    assert error.value.retryable is retryable


def test_embedding_batches_obey_max_batch_size():
    table = MemoryTable()
    service = MockEmbeddingService(
        table,
        EmbeddingConfig(latency_ms=0, requests_per_document=5, max_batch_size=2),
        sleep=lambda _seconds: None,
    )

    result = service.embed_document(b"pdf", "processing-id")

    assert result == {
        "model": "MOCK_VECTOR",
        "chunks": 5,
        "embedding_requests": 3,
        "vector_dimension": 8,
    }


def test_bad_configuration_is_rejected_before_work():
    with pytest.raises(ValueError, match="failure_rate"):
        MockEmbeddingService(MemoryTable(), EmbeddingConfig(failure_rate=1.5))


def test_outage_is_a_retryable_503():
    service = MockEmbeddingService(
        MemoryTable(),
        EmbeddingConfig(latency_ms=0, outage=True),
        sleep=lambda _seconds: None,
    )

    with pytest.raises(MockServiceUnavailableError) as error:
        service.embed_document(b"pdf", "processing-id")

    assert error.value.status_code == 503
    assert error.value.retryable is True


def test_latency_spike_uses_configured_multiplier():
    sleeps = []
    service = MockEmbeddingService(
        MemoryTable(),
        EmbeddingConfig(
            latency_ms=100,
            time_scale=1,
            latency_spike=True,
            latency_spike_multiplier=10,
        ),
        sleep=sleeps.append,
    )

    service.embed_document(b"pdf", "processing-id")

    assert sleeps == [1.0, 1.0, 1.0, 1.0, 1.0]


@pytest.mark.parametrize(
    ("config", "error"),
    [
        (EmbeddingConfig(latency_ms=0, partial_response=True), InvalidEmbeddingResponseError),
        (EmbeddingConfig(latency_ms=0, corrupt_embedding=True), InvalidEmbeddingResponseError),
        (EmbeddingConfig(latency_ms=0, max_batch_payload_bytes=10), MockBadRequestError),
    ],
)
def test_partial_corrupt_or_oversized_response_fails_closed(config, error):
    service = MockEmbeddingService(MemoryTable(), config, sleep=lambda _seconds: None)

    with pytest.raises(error):
        service.embed_document(b"synthetic pdf", "processing-id")
