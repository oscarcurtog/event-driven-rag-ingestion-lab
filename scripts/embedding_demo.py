"""Experimento P7: backpressure SQS y cuota de embeddings en LocalStack."""

import hashlib
import sys
import time
from uuid import uuid4

from ingestion_lab.aws_clients import assert_localstack, client, guard_resource, resource
from ingestion_lab.config import (
    BUCKET,
    EMBEDDING_QUOTA_TABLE,
    LEDGER,
    PIPELINE_VERSION,
    QUEUE,
    SQS_MAX_CONCURRENCY,
    WORKER,
)
from ingestion_lab.dynamodb_ops import ensure_embedding_quota_table, ensure_ledger_table
from ingestion_lab.identifiers import make_document_id, make_processing_id, make_source_revision
from ingestion_lab.mock_embedding import (
    EmbeddingConfig,
    MockEmbeddingService,
    MockThrottlingError,
)
from ingestion_lab.s3_ops import ensure_bucket
from ingestion_lab.sqs_ops import configure_redrive, ensure_queue
from scripts.configure_s3_events import configure as configure_s3_events
from scripts.deploy_lambda import deploy as deploy_lambda
from scripts.preflight import ROOT, check_health

DOCUMENTS_PER_SCENARIO = 26  # 26 × 5 = 130 solicitudes; carga pequeña e intencional.
SCENARIOS = (2, 10, 20)
DEMO_RPM = 100  # Cuota de referencia de la spec; el reloj se acelera en LocalStack.
DEMO_TIME_SCALE = 0.01
LOG_GROUP = f"/aws/lambda/{WORKER}"
FIXTURE = ROOT / "fixtures/synthetic/documento-valido.pdf"


def wait_mapping(lam, mapping_id: str, expected: str, timeout: int = 30) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        state = lam.get_event_source_mapping(UUID=mapping_id)["State"]
        if state == expected:
            return
        time.sleep(0.25)
    raise TimeoutError(f"Event Source Mapping no alcanzó {expected}")


def queue_counts(sqs, queue_url: str) -> dict[str, int]:
    attrs = sqs.get_queue_attributes(
        QueueUrl=queue_url,
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    return {
        "visible": int(attrs.get("ApproximateNumberOfMessages", 0)),
        "in_flight": int(attrs.get("ApproximateNumberOfMessagesNotVisible", 0)),
    }


def configure_mapping(lam, mapping_id: str, *, enabled: bool, maximum_concurrency: int) -> None:
    lam.update_event_source_mapping(
        UUID=mapping_id,
        Enabled=enabled,
        ScalingConfig={"MaximumConcurrency": maximum_concurrency},
    )
    wait_mapping(lam, mapping_id, "Enabled" if enabled else "Disabled")


def configure_worker_profile(
    lam, *, rpm: int, time_scale: float, quota_scope: str | None = None
) -> None:
    config = lam.get_function_configuration(FunctionName=WORKER)
    variables = dict(config.get("Environment", {}).get("Variables", {}))
    variables["LAB_EMBEDDING_RPM"] = str(rpm)
    variables["LAB_EMBEDDING_TIME_SCALE"] = str(time_scale)
    if quota_scope:
        variables["LAB_EMBEDDING_QUOTA_SCOPE"] = quota_scope
    else:
        variables.pop("LAB_EMBEDDING_QUOTA_SCOPE", None)
    lam.update_function_configuration(
        FunctionName=WORKER,
        Environment={"Variables": variables},
    )
    deadline = time.time() + 30
    while time.time() < deadline:
        current = lam.get_function_configuration(FunctionName=WORKER)
        current_variables = current.get("Environment", {}).get("Variables", {})
        scope_matches = current_variables.get("LAB_EMBEDDING_QUOTA_SCOPE") == quota_scope
        if quota_scope is None:
            scope_matches = "LAB_EMBEDDING_QUOTA_SCOPE" not in current_variables
        profile_matches = current_variables.get("LAB_EMBEDDING_RPM") == str(
            rpm
        ) and current_variables.get("LAB_EMBEDDING_TIME_SCALE") == str(time_scale)
        status = current.get("LastUpdateStatus")
        if status == "Successful" and scope_matches and profile_matches:
            return
        if status == "Failed":
            raise RuntimeError("LocalStack no pudo cambiar el perfil del mock")
        time.sleep(0.25)
    raise TimeoutError("Lambda no terminó de actualizar el perfil del mock")


def ensure_lab() -> tuple:
    health = (
        check_health()
    )  # Valida únicamente endpoint/health de LocalStack; no inspecciona otros repos.
    identity = assert_localstack()
    s3, sqs, dynamodb = client("s3"), client("sqs"), client("dynamodb")
    ensure_bucket(s3)
    ensure_queue(sqs)
    configure_redrive(sqs)
    ensure_ledger_table(dynamodb)
    ensure_embedding_quota_table(dynamodb)
    configure_s3_events()
    deploy_lambda(run_preflight=False)
    print(
        f"LocalStack={health.get('version')} account={identity['Account']} "
        f"endpoint validado; credenciales ficticias explícitas"
    )
    return s3, sqs, dynamodb


def demonstrate_throttling(table) -> None:
    config = EmbeddingConfig(
        latency_ms=0,
        time_scale=100,
        requests_per_minute=100,
        max_parallel_requests=200,
        requests_per_document=1,
        wait_for_capacity=False,
    )
    service = MockEmbeddingService(table, config)
    service.reset_metrics()
    rejected = None
    for index in range(101):
        try:
            service.embed_document(b"synthetic", f"no-limiter-{index}")
        except MockThrottlingError as exc:
            rejected = (index + 1, exc.status_code)
            break
    metrics = service.metrics()
    if rejected != (101, 429) or metrics["max_actual_rpm"] > 100:
        raise RuntimeError(f"La prueba negativa de cuota no produjo el 429 esperado: {metrics}")
    print(
        "Sin espera del rate limiter: "
        f"solicitud_rechazada={rejected[0]} HTTP={rejected[1]}; "
        f"actual_rpm_max={metrics['max_actual_rpm']}; throttled={metrics['throttled']}"
    )


def run_scenario(s3, sqs, lam, table, mapping_id: str, queue_url: str, maximum_concurrency: int):
    counts = queue_counts(sqs, queue_url)
    if counts != {"visible": 0, "in_flight": 0}:
        raise RuntimeError(f"La cola debe estar vacía antes del escenario: {counts}")

    configure_mapping(lam, mapping_id, enabled=False, maximum_concurrency=maximum_concurrency)
    run_id = uuid4().hex[:8]
    quota_scope = f"p7-{maximum_concurrency}-{run_id}"
    configure_worker_profile(
        lam,
        rpm=DEMO_RPM,
        time_scale=DEMO_TIME_SCALE,
        quota_scope=quota_scope,
    )
    config = EmbeddingConfig(
        requests_per_minute=DEMO_RPM,
        time_scale=DEMO_TIME_SCALE,
        quota_scope=quota_scope,
    )
    service = MockEmbeddingService(table, config)
    service.reset_metrics()
    keys = [
        f"incoming/p7-{maximum_concurrency}-{run_id}-{index:02d}.pdf"
        for index in range(DOCUMENTS_PER_SCENARIO)
    ]
    for key in keys:
        s3.upload_file(
            str(FIXTURE),
            BUCKET,
            key,
            ExtraArgs={"Metadata": {"synthetic": "true", "experiment": "p7"}},
        )
    deadline = time.time() + 10
    backlog = queue_counts(sqs, queue_url)
    while backlog["visible"] < DOCUMENTS_PER_SCENARIO and time.time() < deadline:
        time.sleep(0.1)
        backlog = queue_counts(sqs, queue_url)
    if backlog["visible"] != DOCUMENTS_PER_SCENARIO:
        raise RuntimeError(f"SQS no conservó el pico esperado de mensajes: {backlog}")

    expected = []
    for key in keys:
        head = s3.head_object(Bucket=BUCKET, Key=key)
        revision, _basis = make_source_revision(version_id=head.get("VersionId"), etag=head["ETag"])
        processing_id = make_processing_id(
            make_document_id(BUCKET, key), revision, PIPELINE_VERSION
        )
        expected.append(processing_id)

    started_ms = int(time.time() * 1000)
    configure_mapping(lam, mapping_id, enabled=True, maximum_concurrency=maximum_concurrency)
    table_resource = resource("dynamodb").Table(LEDGER)
    deadline = time.time() + 90
    while time.time() < deadline:
        items = [
            table_resource.get_item(Key={"processing_id": processing_id}, ConsistentRead=True).get(
                "Item"
            )
            for processing_id in expected
        ]
        counts = queue_counts(sqs, queue_url)
        if all(item and item.get("status") == "COMPLETED" for item in items) and counts == {
            "visible": 0,
            "in_flight": 0,
        }:
            break
        time.sleep(0.1)
    else:
        failures = [item for item in items if not item or item.get("status") != "COMPLETED"]
        raise TimeoutError(
            f"Escenario no completó todos los documentos; pendientes={len(failures)}; queue={counts}"
        )

    metrics_deadline = time.time() + 35
    metrics = service.metrics()
    while metrics["in_flight"] and time.time() < metrics_deadline:
        time.sleep(0.1)
        metrics = service.metrics()
    if metrics["in_flight"]:
        raise TimeoutError(f"Quedaron reservas de embedding en curso: {metrics}")
    expected_requests = DOCUMENTS_PER_SCENARIO * config.requests_per_document
    if metrics["total_actual_requests"] < expected_requests:
        raise RuntimeError(f"Faltan solicitudes simuladas: {metrics}")
    if metrics["max_actual_rpm"] > config.requests_per_minute:
        raise RuntimeError(f"El rate limiter superó la cuota de {config.requests_per_minute} RPM")
    if metrics["throttled"] != 0 or metrics["in_flight"] != 0:
        raise RuntimeError(
            f"El escenario limitado terminó con errores o trabajo en vuelo: {metrics}"
        )

    logs = client("logs")
    invocation_logs = logs.filter_log_events(
        logGroupName=LOG_GROUP,
        startTime=started_ms - 1000,
        interleaved=True,
    ).get("events", [])
    key_hashes = {hashlib.sha256(key.encode()).hexdigest() for key in keys}
    matching = [
        entry
        for entry in invocation_logs
        if any(key_hash in entry["message"] for key_hash in key_hashes)
    ]
    retried_jobs = sum(int(item["attempt_count_app"]) > 1 for item in items)
    print(
        f"MaximumConcurrency={maximum_concurrency}; cuota compartida={DEMO_RPM} RPM: "
        f"backlog inicial={backlog['visible']}; "
        f"documentos COMPLETED={len(items)}/{DOCUMENTS_PER_SCENARIO}; "
        f"documentos con más de un intento={retried_jobs}; "
        f"logs Lambda correlacionados={len(matching)}; "
        f"solicitudes adicionales={metrics['total_actual_requests'] - expected_requests}"
    )
    print(f"  Métricas mock compartidas: {metrics}")


def main() -> int:
    guard_resource(EMBEDDING_QUOTA_TABLE)
    if not FIXTURE.is_file():
        raise FileNotFoundError("Falta fixtures/synthetic/documento-valido.pdf")
    s3, sqs, _dynamodb = ensure_lab()
    lam = client("lambda")
    table = resource("dynamodb").Table(EMBEDDING_QUOTA_TABLE)
    queue_url = sqs.get_queue_url(QueueName=QUEUE)["QueueUrl"]
    mappings = lam.list_event_source_mappings(FunctionName=WORKER)["EventSourceMappings"]
    if len(mappings) != 1:
        raise RuntimeError(f"Se esperaba un mapping SQS→Lambda; encontrados={len(mappings)}")
    mapping_id = mappings[0]["UUID"]
    mapping_info = lam.get_event_source_mapping(UUID=mapping_id)
    if not mapping_info["EventSourceArn"].endswith(f":{QUEUE}"):
        raise RuntimeError("El mapping apunta a una cola inesperada")
    try:
        configure_mapping(lam, mapping_id, enabled=False, maximum_concurrency=SQS_MAX_CONCURRENCY)
        initial = queue_counts(sqs, queue_url)
        settle_deadline = time.time() + 15
        while initial["in_flight"] and time.time() < settle_deadline:
            time.sleep(0.25)
            initial = queue_counts(sqs, queue_url)
        if initial != {"visible": 0, "in_flight": 0}:
            raise RuntimeError(f"Hay mensajes previos; no se consumirán ni borrarán: {initial}")
        demonstrate_throttling(table)
        for maximum_concurrency in SCENARIOS:
            run_scenario(s3, sqs, lam, table, mapping_id, queue_url, maximum_concurrency)
    finally:
        configure_mapping(
            lam,
            mapping_id,
            enabled=False,
            maximum_concurrency=SQS_MAX_CONCURRENCY,
        )
        configure_worker_profile(lam, rpm=100, time_scale=DEMO_TIME_SCALE)
        configure_mapping(
            lam,
            mapping_id,
            enabled=True,
            maximum_concurrency=SQS_MAX_CONCURRENCY,
        )

    final = queue_counts(sqs, queue_url)
    print(f"Cola final: visible={final['visible']} in_flight={final['in_flight']}; ESM=Enabled")
    print("P7 demo completada: 78 PDFs sintéticos; no se llamó a un modelo externo.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
