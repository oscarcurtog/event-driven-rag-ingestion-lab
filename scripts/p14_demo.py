"""Demuestra Blue-Green, watermark por objeto y catch-up en LocalStack."""

import copy
import hashlib
import json
import sys
import tempfile
from collections import defaultdict
from pathlib import Path
from uuid import uuid4

from ingestion_lab.aws_clients import assert_localstack, client, guard_resource, resource
from ingestion_lab.config import P14_BUCKET, P14_ROUTER
from ingestion_lab.dynamodb_ops import ensure_p14_router_table
from ingestion_lab.index_router import (
    IncompatibleEmbeddingModel,
    activate_index,
    resolve_query_index,
)
from ingestion_lab.mock_index import MockIndex
from ingestion_lab.s3_ops import ensure_bucket
from ingestion_lab.version_order import normalize_sequencer
from scripts.preflight import main as preflight

ROUTER_ID = "active"
BLUE_MODEL = "MOCK_VECTOR_E5_v1"
GREEN_MODEL = "MOCK_VECTOR_E5_v2"


def make_pdf(document_id: str, title: str, text: str) -> bytes:
    return f"%PDF-1.4\n{title}\n{text}\n%%EOF\n".encode("utf-8")


def sha256(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def index_document(index, document: dict, model_version: str) -> int:
    lines = document["content"].decode("utf-8").splitlines()[1:-1]
    inserted = 0
    for number, line in enumerate(lines):
        chunk_hash = sha256(line.encode("utf-8"))
        inserted += index.add_chunk(
            document_id=document["document_id"],
            version_id=document["version_id"],
            chunk_id=f"chunk-{number:02d}",
            content_sha256=chunk_hash,
            embedding_model_version=model_version,
        )
    document["chunk_count"] = len(lines)
    document["content_sha256"] = sha256(document["content"])
    return inserted


def write_source(s3, *, key: str, document_id: str, content: bytes, principals: list[str]) -> str:
    response = s3.put_object(
        Bucket=P14_BUCKET,
        Key=key,
        Body=content,
        Metadata={"document-id": document_id, "acl": ",".join(principals), "synthetic": "true"},
    )
    version_id = response.get("VersionId")
    if not version_id:
        raise RuntimeError("El bucket versionado no devolvió VersionId")
    return version_id


def current_snapshot(s3, prefix: str) -> dict[str, dict]:
    """Captura versión actual por key; una marca de borrado no es documento activo."""
    latest: dict[str, tuple[str, dict]] = {}
    paginator = s3.get_paginator("list_object_versions")
    for page in paginator.paginate(Bucket=P14_BUCKET, Prefix=prefix):
        for item in page.get("Versions", []):
            if item.get("IsLatest"):
                latest[item["Key"]] = (item["VersionId"], item)
        for item in page.get("DeleteMarkers", []):
            if item.get("IsLatest"):
                latest[item["Key"]] = (item["VersionId"], {**item, "DeleteMarker": True})

    result = {}
    for key, (version_id, version) in latest.items():
        if version.get("DeleteMarker"):
            continue
        response = s3.get_object(Bucket=P14_BUCKET, Key=key, VersionId=version_id)
        with response["Body"] as stream:
            content = stream.read()
        metadata = response.get("Metadata", {})
        document_id = metadata["document-id"]
        result[document_id] = {
            "document_id": document_id,
            "key": key,
            "version_id": version_id,
            "content": content,
            "content_sha256": sha256(content),
            "allowed_principals": metadata.get("acl", "").split(",") if metadata.get("acl") else [],
        }
    return result


def manifest_sha256(documents: dict[str, dict], model_version: str) -> str:
    rows = [
        {
            "document_id": item["document_id"],
            "key": item["key"],
            "version_id": item["version_id"],
            "content_sha256": item["content_sha256"],
            "allowed_principals": sorted(item["allowed_principals"]),
            "chunk_count": item["chunk_count"],
        }
        for _, item in sorted(documents.items())
    ]
    payload = json.dumps(
        {"embedding_model_version": model_version, "documents": rows},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return sha256(payload)


def apply_event(
    index,
    state: dict[str, dict],
    watermarks: dict[str, str],
    event: dict,
    model_version: str,
) -> str:
    document_id = event["document_id"]
    sequencer = normalize_sequencer(event["sequencer"])
    if sequencer <= watermarks.get(document_id, ""):
        return "STALE_IGNORED"
    if event["event_type"] == "delete":
        index.delete_document(document_id=document_id)
        state.pop(document_id, None)
        watermarks[document_id] = sequencer
        return "DELETE_APPLIED"
    document = copy.deepcopy(event["document"])
    index_document(index, document, model_version)
    state[document_id] = document
    watermarks[document_id] = sequencer
    return "OBJECT_APPLIED"


def catch_up(index, state: dict[str, dict], snapshot: dict, events: list[dict], model: str):
    """Agrupa por key y ordena sequencer solo dentro del documento/key correspondiente."""
    watermarks = {doc_id: normalize_sequencer("A0") for doc_id in snapshot}
    by_document = defaultdict(list)
    for event in events:
        by_document[event["document_id"]].append(event)
    outcomes = []
    for document_id in sorted(by_document):
        ordered = sorted(
            by_document[document_id], key=lambda event: normalize_sequencer(event["sequencer"])
        )
        for event in ordered:
            result = apply_event(index, state, watermarks, event, model)
            outcomes.append(
                {
                    "document_id": document_id,
                    "sequencer": event["sequencer"],
                    "event_type": event["event_type"],
                    "result": result,
                }
            )
    return outcomes, watermarks


def query_active(table, indices, states, *, model: str, principal: str):
    pointer, index = resolve_query_index(
        table, indices, query_embedding_model_version=model, router_id=ROUTER_ID
    )
    documents = states[pointer["active_index_name"]]
    results = []
    for document_id, document in sorted(documents.items()):
        if principal not in document["allowed_principals"]:
            continue
        results.extend(
            index.query_version(document_id=document_id, version_id=document["version_id"])
        )
    return pointer, results


def query_generation(index_name: str, indices, states, *, principal: str) -> list[dict]:
    """Consulta un índice candidato en shadow sin cambiar el router de usuarios."""
    index = indices[index_name]
    results = []
    for document_id, document in sorted(states[index_name].items()):
        if principal in document["allowed_principals"]:
            results.extend(
                index.query_version(document_id=document_id, version_id=document["version_id"])
            )
    return results


def assert_matches_source(
    index, indexed_state: dict[str, dict], source: dict[str, dict], model: str
):
    if set(indexed_state) != set(source):
        raise AssertionError(f"Documentos distintos: índice={set(indexed_state)} S3={set(source)}")
    for document_id, expected in source.items():
        actual = indexed_state[document_id]
        if any(
            actual.get(field) != expected.get(field)
            for field in ("version_id", "content_sha256", "allowed_principals")
        ):
            raise AssertionError(f"Metadatos no coinciden para {document_id}")
        if index.count_chunks(document_id, expected["version_id"]) != 2:
            raise AssertionError(f"Recuento de chunks inesperado para {document_id}")
    if not source or not model:
        raise AssertionError("El índice Green debe tener documentos y modelo")


def run() -> dict:
    identity = assert_localstack()
    s3 = client("s3")
    dynamodb = client("dynamodb")
    ensure_bucket(s3, P14_BUCKET)
    s3.put_bucket_versioning(Bucket=P14_BUCKET, VersioningConfiguration={"Status": "Enabled"})
    ensure_p14_router_table(dynamodb)
    router_table = resource("dynamodb").Table(P14_ROUTER)
    guard_resource(P14_ROUTER)
    old_pointer = router_table.get_item(Key={"router_id": ROUTER_ID}, ConsistentRead=True).get(
        "Item"
    )

    run_id = uuid4().hex[:8]
    prefix = f"incoming/p14-{run_id}/"
    source_keys = {
        f"p14-{run_id}-doc-01": prefix + "doc-01.pdf",
        f"p14-{run_id}-doc-02": prefix + "doc-02.pdf",
        f"p14-{run_id}-doc-03": prefix + "doc-03.pdf",
        f"p14-{run_id}-doc-04": prefix + "doc-04.pdf",
    }
    try:
        initial = [
            ("doc-01", "Circular de prueba", "Texto original uno", ["legal"]),
            ("doc-02", "Política de prueba", "Texto original dos", ["legal", "compliance"]),
            ("doc-03", "Aviso de prueba", "Texto original tres", ["legal"]),
        ]
        for suffix, title, text, principals in initial:
            document_id = f"p14-{run_id}-{suffix}"
            content = make_pdf(document_id, title, text)
            write_source(
                s3,
                key=source_keys[document_id],
                document_id=document_id,
                content=content,
                principals=principals,
            )

        # Snapshot: una versión exacta por key, no un listado vivo reutilizado más tarde.
        snapshot = current_snapshot(s3, prefix)
        if len(snapshot) != 3:
            raise AssertionError(f"Snapshot inicial inesperado: {len(snapshot)} documentos")
        snapshot_watermark = {
            doc_id: item["version_id"] for doc_id, item in sorted(snapshot.items())
        }

        with tempfile.TemporaryDirectory(prefix="fundamento-p14-") as temp_dir:
            blue = MockIndex(Path(temp_dir) / "blue.sqlite")
            green = MockIndex(Path(temp_dir) / "green.sqlite")
            blue_state = copy.deepcopy(snapshot)
            for document in blue_state.values():
                index_document(blue, document, BLUE_MODEL)

            blue_generation = f"{run_id}-blue"
            green_generation = f"{run_id}-green"
            blue_manifest = manifest_sha256(blue_state, BLUE_MODEL)
            router_table.put_item(
                Item={
                    "router_id": ROUTER_ID,
                    "active_generation": blue_generation,
                    "active_index_name": "blue",
                    "embedding_model_version": BLUE_MODEL,
                    "manifest_sha256": blue_manifest,
                }
            )
            indices = {"blue": blue, "green": green}
            states = {"blue": blue_state, "green": {}}

            # Shadow query antes del backfill: usuarios siguen en Blue.
            pointer_before, before_results = query_active(
                router_table, indices, states, model=BLUE_MODEL, principal="legal"
            )
            if pointer_before["active_index_name"] != "blue" or len(before_results) != 6:
                raise AssertionError("Blue debe servir los tres documentos con dos chunks cada uno")

            # Green parte del snapshot; las mutaciones S3 ocurren mientras se construye.
            ordered_snapshot = [snapshot[key] for key in sorted(snapshot)]
            for document in ordered_snapshot[:1]:
                copied = copy.deepcopy(document)
                index_document(green, copied, GREEN_MODEL)
                states["green"][copied["document_id"]] = copied

            doc2 = f"p14-{run_id}-doc-02"
            doc3 = f"p14-{run_id}-doc-03"
            doc4 = f"p14-{run_id}-doc-04"
            v2_doc2 = write_source(
                s3,
                key=source_keys[doc2],
                document_id=doc2,
                content=make_pdf(doc2, "Política actualizada", "Texto actualizado dos"),
                principals=["compliance"],
            )
            v2_doc3 = write_source(
                s3,
                key=source_keys[doc3],
                document_id=doc3,
                content=make_pdf(doc3, "Aviso actualizado", "Texto actualizado tres"),
                principals=["legal"],
            )
            v1_doc4 = write_source(
                s3,
                key=source_keys[doc4],
                document_id=doc4,
                content=make_pdf(doc4, "Nuevo documento", "Texto nuevo cuatro"),
                principals=["legal"],
            )
            delete_doc3 = s3.delete_object(Bucket=P14_BUCKET, Key=source_keys[doc3])
            if not delete_doc3.get("DeleteMarker"):
                raise AssertionError("Se esperaba un DeleteMarker de S3 versionado")

            # Acaba el backfill usando solo las versiones del snapshot, nunca el S3 vivo.
            for document in ordered_snapshot[1:]:
                copied = copy.deepcopy(document)
                index_document(green, copied, GREEN_MODEL)
                states["green"][copied["document_id"]] = copied

            events = [
                {
                    "document_id": doc2,
                    "event_type": "object",
                    "sequencer": "A1",
                    "document": {
                        "document_id": doc2,
                        "key": source_keys[doc2],
                        "version_id": v2_doc2,
                        "content": make_pdf(doc2, "Política actualizada", "Texto actualizado dos"),
                        "allowed_principals": ["compliance"],
                    },
                },
                {
                    "document_id": doc3,
                    "event_type": "object",
                    "sequencer": "A1",
                    "document": {
                        "document_id": doc3,
                        "key": source_keys[doc3],
                        "version_id": v2_doc3,
                        "content": make_pdf(doc3, "Aviso actualizado", "Texto actualizado tres"),
                        "allowed_principals": ["legal"],
                    },
                },
                {
                    "document_id": doc3,
                    "event_type": "delete",
                    "sequencer": "A2",
                    "delete_version_id": delete_doc3["VersionId"],
                },
                {
                    "document_id": doc4,
                    "event_type": "object",
                    "sequencer": "A1",
                    "document": {
                        "document_id": doc4,
                        "key": source_keys[doc4],
                        "version_id": v1_doc4,
                        "content": make_pdf(doc4, "Nuevo documento", "Texto nuevo cuatro"),
                        "allowed_principals": ["legal"],
                    },
                },
            ]
            delivered_out_of_order = [events[2], events[3], events[0], events[1]]

            # Catch-up se aplica a Green; Blue recibe los mismos deltas para que el
            # rollback siga siendo seguro y no reviva el documento borrado.
            green_outcomes, _ = catch_up(
                green, states["green"], snapshot, delivered_out_of_order, GREEN_MODEL
            )
            blue_outcomes, _ = catch_up(
                blue, states["blue"], snapshot, delivered_out_of_order, BLUE_MODEL
            )
            source_after_catchup = current_snapshot(s3, prefix)
            assert_matches_source(green, states["green"], source_after_catchup, GREEN_MODEL)
            assert_matches_source(blue, states["blue"], source_after_catchup, BLUE_MODEL)

            shadow_comparison = {}
            for principal in ("legal", "compliance"):
                blue_shadow = query_generation("blue", indices, states, principal=principal)
                green_shadow = query_generation("green", indices, states, principal=principal)
                blue_ids = sorted({row["document_id"] for row in blue_shadow})
                green_ids = sorted({row["document_id"] for row in green_shadow})
                if blue_ids != green_ids:
                    raise AssertionError(f"Diferencia de documentos en shadow para {principal}")
                shadow_comparison[principal] = {
                    "blue_documents": blue_ids,
                    "green_documents": green_ids,
                    "document_sets_match": True,
                }

            green_manifest = manifest_sha256(states["green"], GREEN_MODEL)
            green_active = activate_index(
                router_table,
                router_id=ROUTER_ID,
                expected_generation=blue_generation,
                generation=green_generation,
                index_name="green",
                embedding_model_version=GREEN_MODEL,
                manifest_sha256=green_manifest,
            )
            green_pointer, green_legal_results = query_active(
                router_table, indices, states, model=GREEN_MODEL, principal="legal"
            )
            _, green_compliance_results = query_active(
                router_table, indices, states, model=GREEN_MODEL, principal="compliance"
            )
            expected_legal = {f"p14-{run_id}-doc-01", f"p14-{run_id}-doc-04"}
            expected_compliance = {f"p14-{run_id}-doc-02"}
            if {row["document_id"] for row in green_legal_results} != expected_legal:
                raise AssertionError("El ACL o el conjunto Green para legal no coincide")
            if {row["document_id"] for row in green_compliance_results} != expected_compliance:
                raise AssertionError("El ACL Green para compliance no coincide")

            try:
                query_active(router_table, indices, states, model=BLUE_MODEL, principal="legal")
            except IncompatibleEmbeddingModel as exc:
                model_mismatch = f"BLOCKED: {exc}"
            else:
                raise AssertionError(
                    "El router permitió mezclar el modelo de consulta Blue con Green"
                )

            blue_vector = blue.query_version(
                document_id=f"p14-{run_id}-doc-01",
                version_id=snapshot[f"p14-{run_id}-doc-01"]["version_id"],
            )[0]["embedding"]
            green_vector = green.query_version(
                document_id=f"p14-{run_id}-doc-01",
                version_id=snapshot[f"p14-{run_id}-doc-01"]["version_id"],
            )[0]["embedding"]
            if blue_vector == green_vector:
                raise AssertionError("Los modelos mock distintos generaron el mismo vector")

            # Rollback CAS: Blue se mantuvo al día durante catch-up, así que no resucita
            # el documento borrado ni pierde altas/updates.
            activate_index(
                router_table,
                router_id=ROUTER_ID,
                expected_generation=green_generation,
                generation=f"{run_id}-blue-rollback",
                index_name="blue",
                embedding_model_version=BLUE_MODEL,
                manifest_sha256=manifest_sha256(states["blue"], BLUE_MODEL),
            )
            rollback_pointer, rollback_results = query_active(
                router_table, indices, states, model=BLUE_MODEL, principal="legal"
            )
            if {row["document_id"] for row in rollback_results} != expected_legal:
                raise AssertionError("El rollback técnico no conserva el estado actual/ACL")

            return {
                "status": "PASS",
                "LocalStackAccount": identity["Account"],
                "run_id": run_id,
                "resources": {"bucket": P14_BUCKET, "router_table": P14_ROUTER},
                "snapshot": {
                    "documents": len(snapshot),
                    "watermark_per_document": snapshot_watermark,
                    "manifest_sha256_blue": blue_manifest,
                },
                "changes_during_backfill": {
                    "object_created_or_updated": 3,
                    "delete_markers": 1,
                    "delivery_order": [
                        f"{event['document_id']}:{event['event_type']}:{event['sequencer']}"
                        for event in delivered_out_of_order
                    ],
                    "green_applied_in_per_document_sequencer_order": green_outcomes,
                    "blue_catchup_applied": len(blue_outcomes),
                    "active_source_after_catchup": len(source_after_catchup),
                },
                "validation": {
                    "green_manifest_sha256": green_manifest,
                    "blue_and_green_match_latest_s3": True,
                    "green_acl_legal_docs": sorted(expected_legal),
                    "green_acl_compliance_docs": sorted(expected_compliance),
                    "shadow_comparison": shadow_comparison,
                    "query_embedding_model_mismatch": model_mismatch,
                    "model_vectors_are_distinct": True,
                },
                "activation": {
                    "active_index": green_active["active_index_name"],
                    "active_model": green_active["embedding_model_version"],
                    "rollback_index": rollback_pointer["active_index_name"],
                    "rollback_model": rollback_pointer["embedding_model_version"],
                    "rollback_kept_source_current": True,
                },
                "limits": [
                    "Change journal/sequencers are deterministic simulation; S3 PUT/VersionId/DeleteMarker are real LocalStack operations.",
                    "SQLite vectors are deterministic mocks; no semantic recall or production latency claim.",
                    "The sample contains three snapshot documents and four changes; it is not the 2,600-event or million-document scale scenario.",
                    "Blue receives catch-up deltas too, modeling a maintained rollback target; partial dual-write recovery is not injected here.",
                ],
            }
    finally:
        if old_pointer:
            router_table.put_item(Item=old_pointer)
        else:
            router_table.delete_item(Key={"router_id": ROUTER_ID})


def main() -> int:
    if preflight():
        return 1
    assert_localstack()
    result = run()
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
