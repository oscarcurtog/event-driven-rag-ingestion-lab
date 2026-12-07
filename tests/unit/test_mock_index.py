from ingestion_lab.mock_index import MockIndex


class FakeHeads:
    def __init__(self, item):
        self.item = item

    def get_item(self, **_kwargs):
        return {"Item": self.item}


def test_query_returns_only_active_version_and_honors_acl_and_tombstone(tmp_path):
    index = MockIndex(tmp_path / "index.sqlite")
    for version_id, count in (("v1", 10), ("v2", 7)):
        for number in range(count):
            index.add_chunk(
                document_id="doc-1",
                version_id=version_id,
                chunk_id=f"chunk-{number:02d}",
                content_sha256=f"sha-{version_id}",
            )

    head = FakeHeads(
        {
            "document_id": "doc-1",
            "active_version_id": "v1",
            "allowed_principals": ["legal"],
            "tombstone": False,
        }
    )
    visible_v1 = index.query_active(head, document_id="doc-1", principal="legal")
    assert len(visible_v1) == 10
    assert {row["version_id"] for row in visible_v1} == {"v1"}
    assert index.query_active(head, document_id="doc-1", principal="other") == []

    head.item["active_version_id"] = "v2"
    visible_v2 = index.query_active(head, document_id="doc-1", principal="legal")
    assert len(visible_v2) == 7
    assert {row["version_id"] for row in visible_v2} == {"v2"}

    head.item["tombstone"] = True
    assert index.query_active(head, document_id="doc-1", principal="legal") == []


def test_model_versions_create_distinct_mock_vector_spaces_and_delete_is_scoped(tmp_path):
    blue = MockIndex(tmp_path / "blue.sqlite")
    green = MockIndex(tmp_path / "green.sqlite")
    arguments = {
        "document_id": "doc-1",
        "version_id": "v1",
        "chunk_id": "chunk-00",
        "content_sha256": "sha-content",
    }
    blue.add_chunk(**arguments, embedding_model_version="MOCK_VECTOR_E5_v1")
    green.add_chunk(**arguments, embedding_model_version="MOCK_VECTOR_E5_v2")

    blue_vector = blue.query_version(document_id="doc-1", version_id="v1")[0]["embedding"]
    green_vector = green.query_version(document_id="doc-1", version_id="v1")[0]["embedding"]
    assert blue_vector != green_vector
    assert green.delete_document(document_id="doc-1") == 1
    assert green.query_version(document_id="doc-1", version_id="v1") == []
    assert len(blue.query_version(document_id="doc-1", version_id="v1")) == 1
