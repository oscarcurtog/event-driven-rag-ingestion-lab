from uuid import uuid4

import pytest

from ingestion_lab.aws_clients import guard_resource, resource
from ingestion_lab.circuit_breaker import CircuitOpenError, DynamoCircuitBreaker
from ingestion_lab.dynamodb_ops import ensure_circuit_breaker_table

pytestmark = pytest.mark.integration


@pytest.fixture
def circuit_table(dynamodb):
    name = f"fundamento-lab-p8-test-{uuid4().hex}"
    ensure_circuit_breaker_table(dynamodb, name)
    table = resource("dynamodb").Table(name)
    try:
        yield table
    finally:
        guard_resource(name)
        dynamodb.delete_table(TableName=name)


def test_breaker_opens_blocks_and_closes_after_one_successful_probe(circuit_table):
    now = [1_000]
    breaker = DynamoCircuitBreaker(
        circuit_table,
        failure_threshold=3,
        cooldown_seconds=5,
        probe_lease_seconds=10,
        clock=lambda: now[0],
    )

    for _ in range(2):
        breaker.record_failure(breaker.before_call())
    assert breaker.state()["state"] == "CLOSED"

    opened = breaker.record_failure(breaker.before_call())
    assert opened["state"] == "OPEN"
    with pytest.raises(CircuitOpenError):
        breaker.before_call()

    now[0] += 5
    probe = breaker.before_call()
    assert probe
    assert breaker.state()["state"] == "HALF_OPEN"
    with pytest.raises(CircuitOpenError):
        breaker.before_call()

    breaker.record_success(probe)
    assert breaker.state()["state"] == "CLOSED"
    assert breaker.state()["consecutive_failures"] == 0
    assert breaker.before_call() is None


def test_failed_half_open_probe_reopens_circuit(circuit_table):
    now = [2_000]
    breaker = DynamoCircuitBreaker(
        circuit_table,
        failure_threshold=1,
        cooldown_seconds=5,
        probe_lease_seconds=10,
        clock=lambda: now[0],
    )

    breaker.record_failure(breaker.before_call())
    now[0] += 5
    probe = breaker.before_call()
    reopened = breaker.record_failure(probe)

    assert reopened["state"] == "OPEN"
    assert reopened["open_until_epoch"] == now[0] + 5
