from ingestion_lab.identifiers import (
    make_document_id,
    make_processing_id,
    make_source_revision,
)


def test_document_identity_is_stable_and_independent_of_delivery_id():
    first = make_document_id("fundamento-lab-docs", "incoming/a.pdf")
    second = make_document_id("fundamento-lab-docs", "incoming/a.pdf")

    assert first == second
    assert first != make_document_id("fundamento-lab-docs", "incoming/b.pdf")


def test_processing_identity_changes_with_revision_or_pipeline():
    document_id = make_document_id("fundamento-lab-docs", "incoming/a.pdf")
    revision, basis = make_source_revision(version_id=None, etag='"abc123"')

    first = make_processing_id(document_id, revision, "emb-v1")

    assert basis == "etag_fallback"
    assert first == make_processing_id(document_id, revision, "emb-v1")
    assert first != make_processing_id(document_id, "etag:def456", "emb-v1")
    assert first != make_processing_id(document_id, revision, "emb-v2")


def test_s3_version_id_takes_precedence_over_etag():
    revision, basis = make_source_revision(version_id="version-2", etag="old-etag")

    assert (revision, basis) == ("version:version-2", "version_id")
