"""Identidades deterministas para que reentregas apunten al mismo trabajo."""

import hashlib


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def make_document_id(bucket: str, key: str, tenant: str = "lab") -> str:
    """Identidad estable del documento lógico; no depende del MessageId SQS."""
    return _digest("\0".join((tenant, bucket, key)))


def make_source_revision(*, version_id: str | None, etag: str | None) -> tuple[str, str]:
    """Usa VersionId; antes de P9, cae de forma explícita al ETag del evento."""
    if version_id:
        return f"version:{version_id}", "version_id"
    if etag:
        return "etag:" + etag.strip('"'), "etag_fallback"
    raise ValueError("El evento S3 necesita VersionId o ETag para identificar la revisión")


def make_processing_id(document_id: str, source_revision: str, pipeline_version: str) -> str:
    """La misma revisión con otro pipeline debe poder procesarse de nuevo."""
    return _digest("\0".join((document_id, source_revision, pipeline_version)))
