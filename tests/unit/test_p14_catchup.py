from copy import deepcopy

from ingestion_lab.mock_index import MockIndex
from ingestion_lab.version_order import normalize_sequencer
from scripts.p14_demo import catch_up, index_document, make_pdf


def test_catch_up_orders_events_per_document_and_keeps_delete_marker_last(tmp_path):
    document_id = "doc-1"
    original = {
        "document_id": document_id,
        "key": "incoming/doc-1.pdf",
        "version_id": "source-v1",
        "content": make_pdf(document_id, "title-v1", "body-v1"),
        "allowed_principals": ["legal"],
    }
    snapshot = {document_id: deepcopy(original)}
    state = {document_id: deepcopy(original)}
    index = MockIndex(tmp_path / "green.sqlite")
    index_document(index, state[document_id], "model-v2")
    update = {
        "document_id": document_id,
        "event_type": "object",
        "sequencer": "A1",
        "document": {
            **original,
            "version_id": "source-v2",
            "content": make_pdf(document_id, "title-v2", "body-v2"),
        },
    }
    delete = {
        "document_id": document_id,
        "event_type": "delete",
        "sequencer": "A2",
        "delete_version_id": "delete-marker-v3",
    }

    # SQS puede entregar el delete antes del PUT anterior para la misma key.
    outcomes, watermarks = catch_up(index, state, snapshot, [delete, update], "model-v2")

    assert [item["event_type"] for item in outcomes] == ["object", "delete"]
    assert outcomes[-1]["result"] == "DELETE_APPLIED"
    assert state == {}
    assert watermarks[document_id] == normalize_sequencer("A2")
    assert index.query_version(document_id=document_id, version_id="source-v1") == []
    assert index.query_version(document_id=document_id, version_id="source-v2") == []
