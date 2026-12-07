import hashlib
import json

import pytest

from scripts.generate_docs import generate_documents
from scripts.run_load_test import drain_s3_test_events
from scripts.upload_docs import upload_manifest


def test_generated_documents_are_valid_sized_and_reproducible(tmp_path):
    first = generate_documents(
        tmp_path / "first", run_id="run-a", count=3, seed="fixed-seed", size_bytes=512
    )
    second = generate_documents(
        tmp_path / "second", run_id="run-a", count=3, seed="fixed-seed", size_bytes=512
    )
    assert [item["sha256"] for item in first] == [item["sha256"] for item in second]
    assert [item["bucket_key"] for item in first] == [
        "incoming/run-a/load-000001.pdf",
        "incoming/run-a/load-000002.pdf",
        "incoming/run-a/load-000003.pdf",
    ]
    for item in first:
        body = (tmp_path / "first" / f"{item['document_id']}.pdf").read_bytes()
        assert len(body) == 512
        assert body.startswith(b"%PDF-1.4")
        assert body.endswith(b"%%EOF\n")
        assert hashlib.sha256(body).hexdigest() == item["sha256"]


def test_generator_rejects_unbounded_count_and_unsafe_run_id(tmp_path):
    with pytest.raises(ValueError, match="count"):
        generate_documents(tmp_path, run_id="run-a", count=10_001, seed="x")
    with pytest.raises(ValueError, match="run_id"):
        generate_documents(tmp_path, run_id="../unsafe", count=1, seed="x")


def test_upload_manifest_checks_hash_before_put(tmp_path):
    file_path = tmp_path / "doc.pdf"
    file_path.write_bytes(b"%PDF-1.4\n%%EOF")
    manifest = [
        {
            "document_id": "doc-1",
            "bucket_key": "incoming/run/doc-1.pdf",
            "filename": str(file_path),
            "sha256": hashlib.sha256(file_path.read_bytes()).hexdigest(),
        }
    ]

    class FakeS3:
        calls = []

        def put_object(self, **kwargs):
            self.calls.append(kwargs)
            return {"ETag": '"etag-1"'}

    s3 = FakeS3()
    result = upload_manifest(s3, "fundamento-lab-p13-test", manifest)
    assert result[0]["etag"] == "etag-1"
    assert s3.calls[0]["Metadata"]["sha256"] == manifest[0]["sha256"]
    assert s3.calls[0]["Metadata"]["synthetic"] == "true"


def test_upload_manifest_refuses_tampered_local_bytes(tmp_path):
    file_path = tmp_path / "doc.pdf"
    file_path.write_bytes(b"changed")
    manifest = [
        {
            "document_id": "doc-1",
            "bucket_key": "incoming/run/doc-1.pdf",
            "filename": str(file_path),
            "sha256": "wrong",
        }
    ]

    class FakeS3:
        def put_object(self, **kwargs):
            raise AssertionError("No debe hacer PUT si el hash no coincide")

    with pytest.raises(ValueError, match="SHA-256"):
        upload_manifest(FakeS3(), "fundamento-lab-p13-test", manifest)


def test_load_runner_deletes_only_the_expected_s3_control_test_event():
    class FakeSQS:
        def __init__(self):
            self.deleted = []
            self.visible_again = []
            self.batches = [
                [
                    {
                        "ReceiptHandle": "control",
                        "Body": json.dumps(
                            {
                                "Service": "Amazon S3",
                                "Event": "s3:TestEvent",
                                "Bucket": "fundamento-lab-p13-docs",
                            }
                        ),
                    }
                ],
                [],
            ]

        def get_queue_url(self, **_kwargs):
            return {"QueueUrl": "local-queue-url"}

        def receive_message(self, **_kwargs):
            return {"Messages": self.batches.pop(0)}

        def delete_message(self, **kwargs):
            self.deleted.append(kwargs["ReceiptHandle"])

        def change_message_visibility(self, **kwargs):
            self.visible_again.append(kwargs["ReceiptHandle"])

    sqs = FakeSQS()
    assert drain_s3_test_events(sqs, "fundamento-lab-p13-queue") == 1
    assert sqs.deleted == ["control"]
    assert sqs.visible_again == []


def test_load_runner_preserves_unexpected_message():
    class FakeSQS:
        deleted = []
        visible_again = []

        def get_queue_url(self, **_kwargs):
            return {"QueueUrl": "local-queue-url"}

        def receive_message(self, **_kwargs):
            if self.deleted or self.visible_again:
                return {"Messages": []}
            return {"Messages": [{"ReceiptHandle": "real-work", "Body": "{}"}]}

        def delete_message(self, **kwargs):
            self.deleted.append(kwargs["ReceiptHandle"])

        def change_message_visibility(self, **kwargs):
            self.visible_again.append(kwargs["ReceiptHandle"])

    sqs = FakeSQS()
    with pytest.raises(RuntimeError, match="no se borraron"):
        drain_s3_test_events(sqs, "fundamento-lab-p13-queue")
    assert sqs.deleted == []
    assert sqs.visible_again == ["real-work"]
