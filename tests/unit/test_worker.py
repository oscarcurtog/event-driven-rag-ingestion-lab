"""Pruebas locales de validación básica del worker, sin AWS."""

import hashlib
import importlib.util
from io import BytesIO
from pathlib import Path

import pytest

from scripts.replay_dlq import inspect_message

WORKER_PATH = Path(__file__).parents[2] / "lambda" / "worker.py"
spec = importlib.util.spec_from_file_location("ingestion_worker", WORKER_PATH)
worker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(worker)


class FakeS3:
    def __init__(self, body: bytes):
        self.body = body

    def get_object(self, **_kwargs):
        return {"Body": BytesIO(self.body)}


def test_valid_pdf_is_downloaded_and_hashed():
    body = b"%PDF-1.4\nsynthetic\n%%EOF"

    result = worker.process_document(FakeS3(body), "fundamento-lab-docs", "incoming/a.pdf")

    assert result == {"size_bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}


def test_corrupt_pdf_is_a_permanent_parse_error():
    with pytest.raises(worker.PermanentParseError, match="cabecera PDF"):
        worker.process_document(FakeS3(b"not a PDF"), "fundamento-lab-docs", "incoming/broken.pdf")


def test_corrupt_pdf_does_not_open_or_probe_the_embedding_circuit():
    class UnexpectedCircuitCall:
        def before_call(self):
            raise AssertionError("Un PDF corrupto no debe consultar el circuit breaker")

    with pytest.raises(worker.PermanentParseError, match="cabecera PDF"):
        worker.process_document(
            FakeS3(b"not a PDF"),
            "fundamento-lab-docs",
            "incoming/broken.pdf",
            embedding_service=object(),
            circuit_breaker=UnexpectedCircuitCall(),
        )


def test_swallowed_exception_looks_successful_to_event_source_mapping():
    def broken_handler_that_swallows():
        try:
            worker.process_document(FakeS3(b"not a PDF"), "fundamento-lab-docs", "incoming/x.pdf")
        except worker.PermanentParseError:
            return {"processed": 0}  # Antipatrón: no vuelve a lanzar la excepción.
        return {"processed": 1}

    def mapping_ack_decision(handler):
        try:
            handler()
        except Exception:
            return "retry"
        return "delete"

    assert mapping_ack_decision(broken_handler_that_swallows) == "delete"


def test_partial_batch_response_reports_only_the_failed_sqs_message():
    records = [{"messageId": f"message-{index}"} for index in range(1, 6)]
    processed = []

    def process_one(message):
        processed.append(message["messageId"])
        if message["messageId"] == "message-4":
            raise worker.PermanentParseError("PDF de prueba inválido")

    response = worker._process_sqs_records(records, process_one, report_batch_item_failures=True)

    assert processed == [f"message-{index}" for index in range(1, 6)]
    assert response == {"batchItemFailures": [{"itemIdentifier": "message-4"}]}


def test_partial_batch_converts_malformed_message_body_into_item_failure():
    records = [{"messageId": "bad-json", "body": "{"}]

    def parse_message(message):
        import json

        json.loads(message["body"])

    response = worker._process_sqs_records(records, parse_message, report_batch_item_failures=True)

    assert response == {"batchItemFailures": [{"itemIdentifier": "bad-json"}]}


def test_without_partial_batch_response_exception_fails_the_whole_invocation():
    records = [{"messageId": "message-1"}, {"messageId": "message-2"}]

    def process_one(message):
        if message["messageId"] == "message-2":
            raise worker.PermanentParseError("fallo")

    with pytest.raises(worker.PermanentParseError):
        worker._process_sqs_records(records, process_one, report_batch_item_failures=False)


class FakeHeadS3:
    def __init__(self, etag: str):
        self.etag = etag

    def head_object(self, **_kwargs):
        return {"ETag": self.etag}


def test_dlq_replay_requires_the_same_s3_object():
    message = {
        "Body": (
            '{"Records":[{"eventName":"ObjectCreated:Put","eventTime":"now",'
            '"s3":{"bucket":{"name":"fundamento-lab-docs"},'
            '"object":{"key":"incoming/doc.pdf","eTag":"abc123"}}}]}'
        ),
        "Attributes": {"ApproximateReceiveCount": "3"},
    }

    details = inspect_message(FakeHeadS3('"abc123"'), message, require_replayable=True)

    assert details["replayable"] is True
    assert details["approximate_receive_count"] == "3"


def test_dlq_replay_blocks_an_object_changed_after_the_event():
    message = {
        "Body": (
            '{"Records":[{"s3":{"bucket":{"name":"fundamento-lab-docs"},'
            '"object":{"key":"incoming/doc.pdf","eTag":"old"}}}]}'
        ),
        "Attributes": {},
    }

    with pytest.raises(ValueError, match="objeto cambió"):
        inspect_message(FakeHeadS3('"new"'), message, require_replayable=True)
