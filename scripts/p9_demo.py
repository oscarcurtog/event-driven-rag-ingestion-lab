"""Prueba P9: versiones S3, eventos duplicados/tardíos y hash exacto por revisión."""

import json
import sys
import time
from urllib.parse import unquote_plus
from uuid import uuid4

from ingestion_lab.aws_clients import assert_localstack, client, resource
from ingestion_lab.config import (
    DOCUMENT_HEADS,
    EMBEDDING_QUOTA_TABLE,
    LEDGER,
    P9_BUCKET,
    P9_QUEUE,
    P9_WORKER,
    PIPELINE_VERSION,
    SQS_MAX_CONCURRENCY,
)
from ingestion_lab.dynamodb_ops import (
    ensure_document_heads_table,
    ensure_embedding_quota_table,
    ensure_ledger_table,
)
from ingestion_lab.identifiers import make_document_id, make_processing_id, make_source_revision
from ingestion_lab.s3_ops import ensure_bucket, sha256
from scripts.configure_s3_events import configure as configure_s3_events
from scripts.deploy_lambda import deploy as deploy_lambda
from scripts.pause_consumer import pause
from scripts.preflight import ROOT, check_health
from scripts.preflight import main as preflight
from scripts.resume_consumer import resume

FIXTURE = ROOT / "fixtures/synthetic/documento-valido.pdf"


def queue_counts(sqs, queue_url: str) -> dict[str, int]:
    attrs = sqs.get_queue_attributes(
        QueueUrl=queue_url,
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    return {
        "visible": int(attrs.get("ApproximateNumberOfMessages", 0)),
        "in_flight": int(attrs.get("ApproximateNumberOfMessagesNotVisible", 0)),
    }


def wait_empty(sqs, queue_url: str, timeout: int = 30) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if queue_counts(sqs, queue_url) == {"visible": 0, "in_flight": 0}:
            return
        time.sleep(0.1)
    raise TimeoutError(f"La cola P9 no quedó vacía: {queue_counts(sqs, queue_url)}")


def wait_message_ack(sqs, queue_url: str, timeout: int = 30) -> None:
    """Espera a que el ESM retire el mensaje; evita aceptar el cero eventual inicial."""
    deadline = time.time() + timeout
    time.sleep(2)
    zero_samples = 0
    while time.time() < deadline:
        if queue_counts(sqs, queue_url) == {"visible": 0, "in_flight": 0}:
            zero_samples += 1
            if zero_samples >= 3:
                return
        else:
            zero_samples = 0
        time.sleep(0.25)
    raise TimeoutError(f"El mapping P9 no confirmó el mensaje: {queue_counts(sqs, queue_url)}")


def wait_ledger(dynamodb, sqs, queue_url: str, processing_id: str, timeout: int = 30) -> dict:
    table = resource("dynamodb").Table(LEDGER)
    deadline = time.time() + timeout
    while time.time() < deadline:
        item = table.get_item(Key={"processing_id": processing_id}, ConsistentRead=True).get("Item")
        if (
            item
            and item.get("status") == "COMPLETED"
            and queue_counts(sqs, queue_url)
            == {
                "visible": 0,
                "in_flight": 0,
            }
        ):
            return item
        time.sleep(0.1)
    raise TimeoutError(f"processing_id no llegó a COMPLETED: {processing_id}")


def collect_s3_events(
    sqs, queue_url: str, expected_versions: set[str], key: str
) -> dict[str, dict]:
    """Lee y elimina solo mensajes sintéticos propios de la cola P9 aislada."""
    collected: dict[str, dict] = {}
    deadline = time.time() + 45
    while time.time() < deadline and set(collected) != expected_versions:
        response = sqs.receive_message(
            QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=1
        )
        for message in response.get("Messages", []):
            body = json.loads(message["Body"])
            records = body.get("Records", [])
            for record in records:
                if record.get("eventSource") != "aws:s3":
                    continue
                obj = record["s3"]["object"]
                version_id = obj.get("versionId")
                if (
                    record["s3"]["bucket"]["name"] != P9_BUCKET
                    or unquote_plus(obj.get("key", "")) != key
                ):
                    raise RuntimeError(f"Evento inesperado en la cola P9: {record}")
                if not version_id or not obj.get("sequencer"):
                    raise RuntimeError(f"Evento P9 sin VersionId o sequencer: {record}")
                collected.setdefault(version_id, record)
            # S3 TestEvent (si existe) y notificaciones de estos fixtures se consumen
            # manualmente para poder reproducir un orden controlado en el mapping.
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=message["ReceiptHandle"])
    if set(collected) != expected_versions:
        raise TimeoutError(
            f"Notificaciones S3 recibidas={len(collected)}/{len(expected_versions)}; "
            f"VersionIds={list(collected)}"
        )
    wait_empty(sqs, queue_url)
    return collected


def set_worker_profile(lam, *, scope: str, latency_ms: str, time_scale: str) -> dict:
    function = lam.get_function_configuration(FunctionName=P9_WORKER)
    variables = dict(function.get("Environment", {}).get("Variables", {}))
    original = dict(variables)
    variables.update(
        {
            "LAB_EMBEDDING_QUOTA_SCOPE": scope,
            "LAB_EMBEDDING_LATENCY_MS": latency_ms,
            "LAB_EMBEDDING_TIME_SCALE": time_scale,
        }
    )
    lam.update_function_configuration(FunctionName=P9_WORKER, Environment={"Variables": variables})
    deadline = time.time() + 30
    while time.time() < deadline:
        latest = lam.get_function_configuration(FunctionName=P9_WORKER)
        current = latest.get("Environment", {}).get("Variables", {})
        if latest.get("LastUpdateStatus") == "Failed":
            raise RuntimeError("No se pudo configurar el perfil de embeddings de P9")
        if (
            latest.get("LastUpdateStatus") == "Successful"
            and current.get("LAB_EMBEDDING_QUOTA_SCOPE") == scope
        ):
            return original
        time.sleep(0.2)
    raise TimeoutError("Lambda P9 no terminó de actualizar su perfil")


def set_environment(lam, variables: dict) -> None:
    lam.update_function_configuration(FunctionName=P9_WORKER, Environment={"Variables": variables})
    deadline = time.time() + 30
    while time.time() < deadline:
        latest = lam.get_function_configuration(FunctionName=P9_WORKER)
        if latest.get("LastUpdateStatus") == "Failed":
            raise RuntimeError("No se pudo restaurar el entorno original de la Lambda P9")
        if latest.get("LastUpdateStatus") == "Successful":
            return
        time.sleep(0.2)
    raise TimeoutError("Lambda P9 no terminó de restaurar su entorno")


def run() -> None:
    health = check_health()
    identity = assert_localstack()
    s3, sqs, lam, dynamodb = (
        client("s3"),
        client("sqs"),
        client("lambda"),
        client("dynamodb"),
    )
    ensure_bucket(s3, P9_BUCKET)
    s3.put_bucket_versioning(Bucket=P9_BUCKET, VersioningConfiguration={"Status": "Enabled"})
    queue_url = sqs.create_queue(QueueName=P9_QUEUE)["QueueUrl"]
    queue_arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])[
        "Attributes"
    ]["QueueArn"]
    ensure_ledger_table(dynamodb)
    ensure_embedding_quota_table(dynamodb)
    ensure_document_heads_table(dynamodb)
    deploy_lambda(
        run_preflight=False,
        function_name=P9_WORKER,
        bucket_name=P9_BUCKET,
        queue_name=P9_QUEUE,
    )
    mapping_list = lam.list_event_source_mappings(EventSourceArn=queue_arn, FunctionName=P9_WORKER)[
        "EventSourceMappings"
    ]
    if len(mapping_list) != 1:
        raise RuntimeError(
            f"Se esperaba un Event Source Mapping P9, encontrados={len(mapping_list)}"
        )
    original_concurrency = int(
        mapping_list[0].get("ScalingConfig", {}).get("MaximumConcurrency", SQS_MAX_CONCURRENCY)
    )
    original_variables = None
    run_id = uuid4().hex[:8]
    key = f"incoming/contrato_p9-{run_id}.pdf"
    quota_scope = f"p9-{run_id}"
    heads = resource("dynamodb").Table(DOCUMENT_HEADS)
    quota = resource("dynamodb").Table(EMBEDDING_QUOTA_TABLE)
    try:
        pause(P9_QUEUE, P9_WORKER)
        configure_s3_events(bucket_name=P9_BUCKET, queue_name=P9_QUEUE)

        content_v1 = FIXTURE.read_bytes()
        content_v2 = content_v1 + b"\n% synthetic update v2\n"
        content_v3 = content_v2  # Solo metadatos: mismos bytes, nueva versión S3.
        uploaded = []
        for revision, body, metadata in (
            ("v1", content_v1, {"synthetic": "true", "revision": "v1"}),
            ("v2", content_v2, {"synthetic": "true", "revision": "v2"}),
            ("v3-metadata-only", content_v3, {"synthetic": "true", "revision": "v3"}),
        ):
            result = s3.put_object(Bucket=P9_BUCKET, Key=key, Body=body, Metadata=metadata)
            version_id = result.get("VersionId")
            if not version_id:
                raise RuntimeError("S3 no devolvió VersionId; Versioning no está activo")
            exact = s3.get_object(Bucket=P9_BUCKET, Key=key, VersionId=version_id)
            with exact["Body"] as stream:
                actual = stream.read()
            if actual != body:
                raise RuntimeError(f"La lectura exacta de {revision} devolvió bytes distintos")
            uploaded.append(
                {
                    "revision": revision,
                    "version_id": version_id,
                    "etag": result["ETag"],
                    "sha256": sha256(actual),
                    "metadata": metadata,
                }
            )
        expected_versions = {item["version_id"] for item in uploaded}
        events = collect_s3_events(sqs, queue_url, expected_versions, key)
        by_revision = {item["revision"]: events[item["version_id"]] for item in uploaded}
        observed_sequencers = {
            item["revision"]: events[item["version_id"]]["s3"]["object"]["sequencer"]
            for item in uploaded
        }
        injected_sequencers = len(set(observed_sequencers.values())) == 1
        if injected_sequencers:
            # LocalStack 2026.10.8 devuelve el mismo sequencer para varios PUTs.
            # Se conserva el evento S3 real y se sustituye solo el campo usado para
            # verificar el orden, con valores sintéticos crecientes por revisión.
            for sequence, item in zip(("A", "B", "C"), uploaded, strict=True):
                by_revision[item["revision"]] = json.loads(
                    json.dumps(by_revision[item["revision"]])
                )
                by_revision[item["revision"]]["s3"]["object"]["sequencer"] = sequence
        document_id = make_document_id(P9_BUCKET, key)
        versions = {item["revision"]: item["version_id"] for item in uploaded}
        processing_ids = {
            item["revision"]: make_processing_id(
                document_id,
                make_source_revision(version_id=item["version_id"], etag=item["etag"])[0],
                PIPELINE_VERSION,
            )
            for item in uploaded
        }

        original_variables = set_worker_profile(
            lam, scope=quota_scope, latency_ms="1", time_scale="0.01"
        )
        resume(
            maximum_concurrency=original_concurrency,
            queue_name=P9_QUEUE,
            function_name=P9_WORKER,
        )
        initial_quota = (
            quota.get_item(Key={"scope": quota_scope}, ConsistentRead=True)
            .get("Item", {})
            .get("total_actual_requests", 0)
        )
        replay_order = [
            ("v1", "primera entrega"),
            ("v1", "duplicado con otro MessageId"),
            ("v2", "actualización de bytes"),
            ("v3-metadata-only", "solo cambia metadata"),
            ("v1", "evento antiguo entregado después de v3"),
        ]
        outputs = []
        for revision, description in replay_order:
            # Publicamos el registro S3 real capturado en SQS; el MessageId SQS será nuevo.
            queued = sqs.send_message(
                QueueUrl=queue_url,
                MessageBody=json.dumps({"Records": [by_revision[revision]]}),
            )
            if description == "evento antiguo entregado después de v3":
                wait_message_ack(sqs, queue_url)
                current = heads.get_item(Key={"document_id": document_id}, ConsistentRead=True)[
                    "Item"
                ]
                if current.get("latest_version_id") != versions["v3-metadata-only"]:
                    raise AssertionError(f"Evento tardío hizo retroceder el head: {current}")
                state = quota.get_item(Key={"scope": quota_scope}, ConsistentRead=True)["Item"]
                if int(state["total_actual_requests"]) != int(initial_quota) + 15:
                    raise AssertionError("El evento antiguo generó llamadas extra al embedding")
                outputs.append(
                    {
                        "event": description,
                        "result": "IGNORED_STALE",
                        "message_id": queued["MessageId"],
                        "latest_version_id": current["latest_version_id"],
                        "embedding_requests": int(state["total_actual_requests"]),
                    }
                )
                continue

            if description == "duplicado con otro MessageId":
                wait_message_ack(sqs, queue_url)
                item = (
                    resource("dynamodb")
                    .Table(LEDGER)
                    .get_item(Key={"processing_id": processing_ids["v1"]}, ConsistentRead=True)[
                        "Item"
                    ]
                )
                state = quota.get_item(Key={"scope": quota_scope}, ConsistentRead=True)["Item"]
                if int(item["attempt_count_app"]) != 1:
                    raise AssertionError(f"Duplicado volvió a adquirir el ledger: {item}")
                if int(state["total_actual_requests"]) != int(initial_quota) + 5:
                    raise AssertionError("El duplicado generó llamadas extra al embedding")
                outputs.append(
                    {
                        "event": description,
                        "result": "DUPLICATE_NOOP",
                        "message_id": queued["MessageId"],
                        "processing_id": processing_ids["v1"],
                        "attempt_count_app": int(item["attempt_count_app"]),
                        "embedding_requests": int(state["total_actual_requests"]),
                    }
                )
                continue

            item = wait_ledger(dynamodb, sqs, queue_url, processing_ids[revision])
            head = heads.get_item(Key={"document_id": document_id}, ConsistentRead=True)["Item"]
            if head.get("latest_version_id") != versions[revision]:
                raise AssertionError(f"El head no avanzó a {revision}: {head}")
            expected_hash = next(
                entry["sha256"] for entry in uploaded if entry["revision"] == revision
            )
            if item.get("content_sha256") != expected_hash:
                raise AssertionError(f"SHA-256 del ledger no coincide con {revision}")
            expected_metadata = next(
                entry["metadata"] for entry in uploaded if entry["revision"] == revision
            )
            if item.get("source_metadata") != expected_metadata:
                raise AssertionError(f"Metadata de S3 no quedó registrada para {revision}")
            outputs.append(
                {
                    "event": description,
                    "status": item["status"],
                    "processing_id": processing_ids[revision],
                    "version_id": versions[revision],
                    "sha256": item["content_sha256"],
                    "source_metadata": item["source_metadata"],
                    "sequencer": head["latest_sequencer"].lstrip("0"),
                    "head_update": "ADVANCED",
                }
            )

        if uploaded[1]["sha256"] != uploaded[2]["sha256"]:
            raise AssertionError("La prueba metadata-only debía conservar el hash de v2")
        if processing_ids["v2"] == processing_ids["v3-metadata-only"]:
            raise AssertionError("VersionIds distintos deben producir processing_id distintos")
        print(
            json.dumps(
                {
                    "LocalStack": health.get("version"),
                    "Account": identity["Account"],
                    "RunId": run_id,
                    "Bucket": P9_BUCKET,
                    "Key": key,
                    "document_id": document_id,
                    "uploads": uploaded,
                    "event_sequencers_from_localstack": observed_sequencers,
                    "sequencers_injected_for_order_test": injected_sequencers,
                    "event_sequencers_replayed": {
                        item["revision"]: by_revision[item["revision"]]["s3"]["object"]["sequencer"]
                        for item in uploaded
                    },
                    "replay_results": outputs,
                    "final_head": heads.get_item(
                        Key={"document_id": document_id}, ConsistentRead=True
                    )["Item"],
                    "final_embedding_requests": int(
                        quota.get_item(Key={"scope": quota_scope}, ConsistentRead=True)["Item"][
                            "total_actual_requests"
                        ]
                    ),
                    "queue": queue_counts(sqs, queue_url),
                },
                indent=2,
                sort_keys=True,
            )
        )
    finally:
        if original_variables is not None:
            set_environment(lam, original_variables)
        resume(
            maximum_concurrency=original_concurrency,
            queue_name=P9_QUEUE,
            function_name=P9_WORKER,
        )


def main() -> int:
    if preflight():
        return 1
    run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
