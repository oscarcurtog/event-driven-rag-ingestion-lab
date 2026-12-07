"""Prueba P10: indexación parcial, activación CAS, ACL, rollback y tombstone."""

import json
import sys
import tempfile
import time
from pathlib import Path
from uuid import uuid4

from ingestion_lab.aws_clients import assert_localstack, client, resource
from ingestion_lab.config import DOCUMENT_HEADS, P9_BUCKET
from ingestion_lab.dynamodb_ops import ensure_document_heads_table
from ingestion_lab.identifiers import make_document_id
from ingestion_lab.mock_index import MockIndex
from ingestion_lab.publication import (
    PublishConflict,
    begin_publish,
    promote_active_version,
    tombstone_document,
    update_active_acl,
)
from ingestion_lab.s3_ops import sha256
from ingestion_lab.version_order import is_stale_event, normalize_sequencer
from scripts.preflight import ROOT
from scripts.preflight import main as preflight


class IndexWriteError(RuntimeError):
    """Fallo inyectado del índice mock durante la escritura parcial de una versión."""


def _write_chunks(
    index, *, document_id: str, version_id: str, content_sha256: str, start: int, end: int
) -> int:
    added = 0
    for number in range(start, end):
        added += index.add_chunk(
            document_id=document_id,
            version_id=version_id,
            chunk_id=f"chunk-{number:02d}",
            content_sha256=content_sha256,
        )
    return added


def _promote(
    table,
    *,
    document_id: str,
    version_id: str,
    content_sha256: str,
    chunk_count: int,
    expected_active: str | None,
    owner: str,
    now: int,
    acl: list[str] | None = None,
) -> dict:
    begin_publish(
        table,
        document_id=document_id,
        owner_token=owner,
        now_epoch=now,
        lease_seconds=20,
    )
    return promote_active_version(
        table,
        document_id=document_id,
        version_id=version_id,
        content_sha256=content_sha256,
        chunk_count=chunk_count,
        expected_active_version=expected_active,
        owner_token=owner,
        now_epoch=now + 1,
        allowed_principals=acl,
    )


def _assert_blocked(action, reason: str) -> str:
    try:
        action()
    except PublishConflict as exc:
        return f"BLOCKED: {reason}: {exc}"
    raise AssertionError(f"La acción debía bloquearse: {reason}")


def run() -> None:
    identity = assert_localstack()
    s3 = client("s3")
    dynamodb = client("dynamodb")
    ensure_document_heads_table(dynamodb)
    heads = resource("dynamodb").Table(DOCUMENT_HEADS)
    run_id = uuid4().hex[:8]
    key = f"p10/incoming/contrato-{run_id}.pdf"  # fuera del filtro incoming/ de P9
    document_id = make_document_id(P9_BUCKET, key)
    original = (ROOT / "fixtures/synthetic/documento-valido.pdf").read_bytes()
    updated = original + b"\n% p10 synthetic v2\n"

    v1_put = s3.put_object(
        Bucket=P9_BUCKET,
        Key=key,
        Body=original,
        Metadata={"synthetic": "true", "revision": "v1", "acl": "legal-team"},
    )
    v2_put = s3.put_object(
        Bucket=P9_BUCKET,
        Key=key,
        Body=updated,
        Metadata={"synthetic": "true", "revision": "v2", "acl": "legal-team"},
    )
    v1, v2 = v1_put["VersionId"], v2_put["VersionId"]
    if not v1 or not v2 or v1 == v2:
        raise RuntimeError("S3 Versioning debe producir dos VersionIds distintos")
    sha_v1, sha_v2 = sha256(original), sha256(updated)
    if sha_v1 == sha_v2:
        raise AssertionError("La fixture v2 debe contener bytes nuevos")

    # Watermark de origen y policy legal para el documento sintético de este run.
    heads.put_item(
        Item={
            "document_id": document_id,
            "key": key,
            "latest_version_id": v2,
            "latest_content_sha256": sha_v2,
            "latest_sequencer": normalize_sequencer("C"),
            "legally_valid_versions": [v1, v2],
            "tombstone": False,
        }
    )
    now = int(time.time())
    results: dict[str, object] = {
        "run_id": run_id,
        "document_id": document_id,
        "key": key,
        "version_ids": {"v1": v1, "v2": v2},
        "sha256": {"v1": sha_v1, "v2": sha_v2},
    }

    with tempfile.TemporaryDirectory(prefix="fundamento-p10-") as temp_dir:
        index = MockIndex(Path(temp_dir) / "mock-index.sqlite")

        # Indexa v1 y la publica. Repetir un chunk no duplica el registro del índice.
        _write_chunks(
            index, document_id=document_id, version_id=v1, content_sha256=sha_v1, start=0, end=10
        )
        duplicate_inserted = index.add_chunk(
            document_id=document_id,
            version_id=v1,
            chunk_id="chunk-00",
            content_sha256=sha_v1,
        )
        if duplicate_inserted or index.count_chunks(document_id, v1) != 10:
            raise AssertionError("La escritura repetida de un chunk no fue idempotente")
        _promote(
            heads,
            document_id=document_id,
            version_id=v1,
            content_sha256=sha_v1,
            chunk_count=10,
            expected_active=None,
            owner=f"publish-v1-{run_id}",
            now=now,
            acl=["legal-team"],
        )
        active_v1 = index.query_active(heads, document_id=document_id, principal="legal-team")
        if len(active_v1) != 10 or {row["version_id"] for row in active_v1} != {v1}:
            raise AssertionError("v1 debe ser activa con 10 chunks")

        # Falla después de escribir el séptimo chunk de v2: el índice tiene parciales,
        # pero el puntero todavía señala v1.
        try:
            for number in range(12):
                index.add_chunk(
                    document_id=document_id,
                    version_id=v2,
                    chunk_id=f"chunk-{number:02d}",
                    content_sha256=sha_v2,
                )
                if number == 6:
                    raise IndexWriteError("fallo inyectado tras chunk-06 (7/12)")
        except IndexWriteError as exc:
            injected_error = f"{type(exc).__name__}: {exc}"
        else:
            raise AssertionError("El fallo inyectado del índice no se produjo")
        partial_active = index.query_active(heads, document_id=document_id, principal="legal-team")
        partial_versions = sorted({row["version_id"] for row in partial_active})
        partial_v2_count = index.count_chunks(document_id, v2)
        if len(partial_active) != 10 or partial_versions != [v1]:
            raise AssertionError("v2 parcial se filtró en la consulta normal")

        # Completa los cinco chunks restantes y comprueba el conjunto antes de publicar.
        _write_chunks(
            index, document_id=document_id, version_id=v2, content_sha256=sha_v2, start=7, end=12
        )
        if index.count_chunks(document_id, v2) != 12:
            raise AssertionError("v2 debería tener 12 chunks antes de publicar")
        _promote(
            heads,
            document_id=document_id,
            version_id=v2,
            content_sha256=sha_v2,
            chunk_count=12,
            expected_active=v1,
            owner=f"publish-v2-{run_id}",
            now=now + 30,
        )
        active_v2 = index.query_active(heads, document_id=document_id, principal="legal-team")
        if len(active_v2) != 12 or {row["version_id"] for row in active_v2} != {v2}:
            raise AssertionError("La búsqueda normal debe devolver solo los 12 chunks de v2")

        # Propietario antiguo pierde el lease; su CAS no puede hacer rollback. El owner
        # nuevo sí puede volver a v1 mientras la política la considere legal.
        lease_now = now + 60
        begin_publish(
            heads,
            document_id=document_id,
            owner_token=f"owner-obsoleto-{run_id}",
            now_epoch=lease_now,
            lease_seconds=2,
        )
        begin_publish(
            heads,
            document_id=document_id,
            owner_token=f"owner-actual-{run_id}",
            now_epoch=lease_now + 3,
            lease_seconds=20,
        )
        stale_owner_result = _assert_blocked(
            lambda: promote_active_version(
                heads,
                document_id=document_id,
                version_id=v1,
                content_sha256=sha_v1,
                chunk_count=10,
                expected_active_version=v2,
                owner_token=f"owner-obsoleto-{run_id}",
                now_epoch=lease_now + 4,
            ),
            "owner con lease vencido no cambia active_version",
        )
        promote_active_version(
            heads,
            document_id=document_id,
            version_id=v1,
            content_sha256=sha_v1,
            chunk_count=10,
            expected_active_version=v2,
            owner_token=f"owner-actual-{run_id}",
            now_epoch=lease_now + 5,
        )
        rollback_result = index.query_active(heads, document_id=document_id, principal="legal-team")
        if len(rollback_result) != 10 or {row["version_id"] for row in rollback_result} != {v1}:
            raise AssertionError("Rollback legal debería exponer solo v1")

        # Recupera v2 y marca v1 inválida; rollback técnico no debe resucitarla.
        _promote(
            heads,
            document_id=document_id,
            version_id=v2,
            content_sha256=sha_v2,
            chunk_count=12,
            expected_active=v1,
            owner=f"republish-v2-{run_id}",
            now=lease_now + 30,
        )
        heads.update_item(
            Key={"document_id": document_id},
            UpdateExpression="SET legally_valid_versions=:valid",
            ExpressionAttributeValues={":valid": [v2]},
        )
        legal_rollback_result = _assert_blocked(
            lambda: _promote(
                heads,
                document_id=document_id,
                version_id=v1,
                content_sha256=sha_v1,
                chunk_count=10,
                expected_active=v2,
                owner=f"illegal-rollback-{run_id}",
                now=lease_now + 60,
            ),
            "rollback bloqueado porque v1 ya no es legalmente válida",
        )
        after_legal_check = index.query_active(
            heads, document_id=document_id, principal="legal-team"
        )
        if len(after_legal_check) != 12 or {row["version_id"] for row in after_legal_check} != {v2}:
            raise AssertionError("El rechazo legal debe mantener v2 activa")

        # Cambio ACL independiente del hash/contenido; el selector la aplica al consultar.
        sha_before_acl = heads.get_item(Key={"document_id": document_id}, ConsistentRead=True)[
            "Item"
        ]["active_content_sha256"]
        count_before_acl = index.count_chunks(document_id, v2)
        update_active_acl(
            heads,
            document_id=document_id,
            expected_active_version=v2,
            principals=["compliance-team"],
        )
        old_principal = index.query_active(heads, document_id=document_id, principal="legal-team")
        new_principal = index.query_active(
            heads, document_id=document_id, principal="compliance-team"
        )
        sha_after_acl = heads.get_item(Key={"document_id": document_id}, ConsistentRead=True)[
            "Item"
        ]["active_content_sha256"]
        count_after_acl = index.count_chunks(document_id, v2)
        if sha_before_acl != sha_after_acl or count_before_acl != count_after_acl:
            raise AssertionError("Cambiar ACL no debe modificar contenido ni reindexar chunks")
        if old_principal or len(new_principal) != 12:
            raise AssertionError("La actualización de ACL no filtró la búsqueda")

        delete = s3.delete_object(Bucket=P9_BUCKET, Key=key)
        delete_marker_version = delete.get("VersionId")
        if not delete.get("DeleteMarker") or not delete_marker_version:
            raise RuntimeError("S3 Versioning no devolvió el DeleteMarker esperado")
        tombstone_document(
            heads,
            document_id=document_id,
            expected_active_version=v2,
            delete_version_id=delete_marker_version,
            delete_sequencer="D",
        )
        after_delete = index.query_active(
            heads, document_id=document_id, principal="compliance-team"
        )
        if after_delete:
            raise AssertionError("Los chunks deben dejar de ser consultables tras tombstone")
        stale_old_event = is_stale_event(heads, document_id=document_id, sequencer="B")
        resurrection_result = _assert_blocked(
            lambda: _promote(
                heads,
                document_id=document_id,
                version_id=v2,
                content_sha256=sha_v2,
                chunk_count=12,
                expected_active=v2,
                owner=f"resurrection-{run_id}",
                now=lease_now + 90,
            ),
            "el tombstone bloquea publicación/resurrección por evento viejo",
        )
        if not stale_old_event:
            raise AssertionError("El evento anterior al DeleteMarker debería quedar obsoleto")

        results = {
            "LocalStackAccount": identity["Account"],
            "run_id": run_id,
            "document_id": document_id,
            "key": key,
            "source_versions": {"v1": v1, "v2": v2, "delete_marker": delete_marker_version},
            "partial_v2": {
                "injected_failure": injected_error,
                "stored_chunks_at_failure": partial_v2_count,
                "visible_chunks": len(partial_active),
                "visible_versions": partial_versions,
            },
            "completed_v2": {
                "stored_v1_chunks": index.count_chunks(document_id, v1),
                "stored_v2_chunks": index.count_chunks(document_id, v2),
                "query_versions": sorted({row["version_id"] for row in active_v2}),
            },
            "rollback": {"active_chunks": len(rollback_result), "stale_owner": stale_owner_result},
            "legal_policy": legal_rollback_result,
            "acl": {
                "legal_team_visible": len(old_principal),
                "compliance_team_visible": len(new_principal),
                "content_sha256_unchanged": sha_before_acl == sha_after_acl,
                "chunk_count_unchanged": count_before_acl == count_after_acl,
            },
            "tombstone": {
                "search_results_after_delete": len(after_delete),
                "old_event_is_stale": stale_old_event,
                "resurrection": resurrection_result,
            },
            "final_head": heads.get_item(Key={"document_id": document_id}, ConsistentRead=True)[
                "Item"
            ],
        }
    print(json.dumps(results, indent=2, sort_keys=True, default=str))


def main() -> int:
    if preflight():
        return 1
    run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
