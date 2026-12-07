"""Práctica P8: outage, DLQ, pausa, probe HALF_OPEN y reanudación gradual."""

import argparse
import json
import sys
import time
from uuid import uuid4

from ingestion_lab.aws_clients import assert_localstack, client, resource
from ingestion_lab.circuit_breaker import DynamoCircuitBreaker, reset_for_experiment
from ingestion_lab.config import (
    CIRCUIT_BREAKER_TABLE,
    LEDGER,
    P8_BUCKET,
    P8_QUEUE,
    P8_WORKER,
    PIPELINE_VERSION,
    SQS_MAX_CONCURRENCY,
)
from ingestion_lab.dynamodb_ops import (
    ensure_circuit_breaker_table,
    ensure_embedding_quota_table,
    ensure_ledger_table,
)
from ingestion_lab.identifiers import make_document_id, make_processing_id, make_source_revision
from scripts.bootstrap import ensure_p8_resources
from scripts.configure_s3_events import configure as configure_s3_events
from scripts.deploy_lambda import deploy as deploy_lambda
from scripts.pause_consumer import pause
from scripts.preflight import ROOT, check_health
from scripts.preflight import main as preflight
from scripts.resume_consumer import resume

FIXTURE = ROOT / "fixtures/synthetic/documento-valido.pdf"
FAILURE_THRESHOLD = 3
COOLDOWN_SECONDS = 3
OUTAGE_DOCUMENTS = 4
PAUSED_DOCUMENTS = 200


def wait_for_mapping(lam, mapping_id: str, expected: str, timeout: int = 30) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        current = lam.get_event_source_mapping(UUID=mapping_id)
        if current["State"] == expected:
            return
        time.sleep(0.1)
    raise TimeoutError(f"El mapping no alcanzó el estado {expected}")


def queue_counts(sqs, queue_url: str) -> dict[str, int]:
    attrs = sqs.get_queue_attributes(
        QueueUrl=queue_url,
        AttributeNames=[
            "ApproximateNumberOfMessages",
            "ApproximateNumberOfMessagesNotVisible",
        ],
    )["Attributes"]
    return {
        "visible": int(attrs.get("ApproximateNumberOfMessages", 0)),
        "in_flight": int(attrs.get("ApproximateNumberOfMessagesNotVisible", 0)),
    }


def wait_for_queue(sqs, queue_url: str, expected: dict[str, int], timeout: int = 30) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        current = queue_counts(sqs, queue_url)
        if all(current[key] == value for key, value in expected.items()):
            return current
        time.sleep(0.1)
    raise TimeoutError(f"La cola no alcanzó {expected}; estado={queue_counts(sqs, queue_url)}")


def configure_worker(lam, *, failure_rate: float, time_scale: float, quota_scope: str) -> None:
    current = lam.get_function_configuration(FunctionName=P8_WORKER)
    variables = dict(current.get("Environment", {}).get("Variables", {}))
    variables.update(
        {
            "LAB_EMBEDDING_FAILURE_RATE": str(failure_rate),
            "LAB_EMBEDDING_FAILURE_MODE": "503",
            "LAB_EMBEDDING_LATENCY_MS": "500",
            "LAB_EMBEDDING_TIME_SCALE": str(time_scale),
            "LAB_EMBEDDING_SEED": f"p8-{quota_scope}",
            "LAB_EMBEDDING_QUOTA_SCOPE": quota_scope,
            "LAB_CIRCUIT_FAILURE_THRESHOLD": str(FAILURE_THRESHOLD),
            "LAB_CIRCUIT_COOLDOWN_SECONDS": str(COOLDOWN_SECONDS),
            "LAB_CIRCUIT_PROBE_LEASE_SECONDS": "30",
        }
    )
    lam.update_function_configuration(FunctionName=P8_WORKER, Environment={"Variables": variables})
    deadline = time.time() + 30
    while time.time() < deadline:
        latest = lam.get_function_configuration(FunctionName=P8_WORKER)
        if latest.get("LastUpdateStatus") == "Failed":
            raise RuntimeError("LocalStack no pudo actualizar el perfil de la Lambda")
        if latest.get("LastUpdateStatus") == "Successful" and latest.get("Environment", {}).get(
            "Variables", {}
        ).get("LAB_EMBEDDING_FAILURE_RATE") == str(failure_rate):
            return
        time.sleep(0.1)
    raise TimeoutError("Lambda no terminó de actualizar el perfil de fallo")


def upload_documents(s3, run_id: str, label: str, count: int) -> list[str]:
    keys = [f"incoming/p8-{run_id}-{label}-{index:03d}.pdf" for index in range(count)]
    for key in keys:
        s3.upload_file(
            str(FIXTURE),
            P8_BUCKET,
            key,
            ExtraArgs={"Metadata": {"synthetic": "true", "experiment": "p8"}},
        )
    return keys


def wait_for_notifications(sqs, queue_url: str, count: int, timeout: int = 30) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        current = queue_counts(sqs, queue_url)
        if current["visible"] + current["in_flight"] >= count:
            return current
        time.sleep(0.1)
    raise TimeoutError(f"S3 no entregó {count} notificaciones; cola={queue_counts(sqs, queue_url)}")


def expected_processing_ids(s3, keys: list[str]) -> list[str]:
    expected = []
    for key in keys:
        head = s3.head_object(Bucket=P8_BUCKET, Key=key)
        revision, _basis = make_source_revision(
            version_id=head.get("VersionId"), etag=head.get("ETag")
        )
        expected.append(
            make_processing_id(make_document_id(P8_BUCKET, key), revision, PIPELINE_VERSION)
        )
    return expected


def wait_for_completed(dynamodb, sqs, queue_url: str, keys: list[str], timeout: int = 120) -> None:
    processing_ids = expected_processing_ids(client("s3"), keys)
    deadline = time.time() + timeout
    while time.time() < deadline:
        pending = []
        for start in range(0, len(processing_ids), 100):
            batch = processing_ids[start : start + 100]
            response = dynamodb.batch_get_item(
                RequestItems={
                    LEDGER: {
                        "Keys": [{"processing_id": {"S": value}} for value in batch],
                        "ConsistentRead": True,
                    }
                }
            )
            items = response.get("Responses", {}).get(LEDGER, [])
            completed = {
                item["processing_id"]["S"]
                for item in items
                if item.get("status", {}).get("S") == "COMPLETED"
            }
            pending.extend(value for value in batch if value not in completed)
        counts = queue_counts(sqs, queue_url)
        if not pending and counts == {"visible": 0, "in_flight": 0}:
            return
        time.sleep(0.25)
    raise TimeoutError(
        f"Documentos no completados={len(pending)}; cola={queue_counts(sqs, queue_url)}"
    )


def find_mapping(lam, queue_arn: str) -> dict:
    mappings = lam.list_event_source_mappings(EventSourceArn=queue_arn, FunctionName=P8_WORKER)[
        "EventSourceMappings"
    ]
    if len(mappings) != 1:
        raise RuntimeError(f"Se esperaba un mapping principal; encontrados={len(mappings)}")
    return mappings[0]


def run(
    *, paused_documents: int = PAUSED_DOCUMENTS, outage_seconds: int = 0, drain_timeout: int = 1200
) -> None:
    if paused_documents < 1 or outage_seconds < 0 or drain_timeout < 1:
        raise ValueError(
            "Documentos y timeout deben ser positivos; outage_seconds no puede ser negativo"
        )
    health = check_health()
    identity = assert_localstack()
    s3, sqs, lam, dynamodb = (
        client("s3"),
        client("sqs"),
        client("lambda"),
        client("dynamodb"),
    )
    p8 = ensure_p8_resources(s3, sqs)
    queue = p8
    dlq = p8
    ensure_ledger_table(dynamodb)
    ensure_embedding_quota_table(dynamodb)
    ensure_circuit_breaker_table(dynamodb)
    configure_s3_events(bucket_name=P8_BUCKET, queue_name=P8_QUEUE)
    deploy_lambda(
        run_preflight=False,
        function_name=P8_WORKER,
        bucket_name=P8_BUCKET,
        queue_name=P8_QUEUE,
    )

    queue_url = queue["QueueUrl"]
    dlq_url = dlq["DLQUrl"]
    queue_arn = queue["QueueArn"]
    mapping = find_mapping(lam, queue_arn)
    mapping_id = mapping["UUID"]
    # S3 puede enviar s3:TestEvent al crear la configuración de notificaciones.
    wait_for_queue(sqs, queue_url, {"visible": 0, "in_flight": 0}, timeout=15)
    initial_counts = queue_counts(sqs, queue_url)
    if initial_counts["visible"] or initial_counts["in_flight"]:
        raise RuntimeError(f"Cola P8 no vacía antes de la práctica: {initial_counts}")
    initial_dlq = queue_counts(sqs, dlq_url)["visible"]
    function_before = lam.get_function_configuration(FunctionName=P8_WORKER)
    original_variables = dict(function_before.get("Environment", {}).get("Variables", {}))
    original_concurrency = int(
        mapping.get("ScalingConfig", {}).get("MaximumConcurrency", SQS_MAX_CONCURRENCY)
    )
    run_id = uuid4().hex[:8]
    breaker_table = resource("dynamodb").Table(CIRCUIT_BREAKER_TABLE)

    print(
        f"P8 LocalStack={health.get('version')} Account={identity['Account']} "
        f"run_id={run_id}; DLQ previa={initial_dlq} (se conserva)"
    )
    try:
        # Una Lambda ya iniciada puede terminar después de que pause() deshabilite el polling.
        reset_for_experiment(breaker_table)
        configure_worker(lam, failure_rate=0, time_scale=0.5, quota_scope=f"p8-flight-{run_id}")
        lam.update_event_source_mapping(
            UUID=mapping_id, Enabled=True, ScalingConfig={"MaximumConcurrency": 2}
        )
        wait_for_mapping(lam, mapping_id, "Enabled")
        in_flight_key = upload_documents(s3, run_id, "inflight", 1)[0]
        wait_for_notifications(sqs, queue_url, 1)
        deadline = time.time() + 10
        while time.time() < deadline:
            counts = queue_counts(sqs, queue_url)
            if counts["in_flight"] == 1:
                break
            time.sleep(0.025)
        else:
            raise TimeoutError("No se observó el mensaje en vuelo antes de pausar")
        paused = pause(P8_QUEUE, P8_WORKER)
        print(f"Pausa solicitada con una invocación en vuelo: {paused['state']}; cola={counts}")
        wait_for_completed(dynamodb, sqs, queue_url, [in_flight_key])
        print("La invocación iniciada antes de la pausa terminó; SQS confirmó su mensaje.")

        # El negative control deja el mapping encendido: OPEN protege al proveedor,
        # pero SQS sigue redeliverando y la política acaba enviando mensajes a DLQ.
        reset_for_experiment(breaker_table)
        configure_worker(lam, failure_rate=1, time_scale=0.01, quota_scope=f"p8-storm-{run_id}")
        outage_keys = upload_documents(s3, run_id, "storm", OUTAGE_DOCUMENTS)
        wait_for_notifications(sqs, queue_url, OUTAGE_DOCUMENTS)
        lam.update_event_source_mapping(
            UUID=mapping_id, Enabled=True, ScalingConfig={"MaximumConcurrency": 2}
        )
        wait_for_mapping(lam, mapping_id, "Enabled")
        deadline = time.time() + 110
        breaker_state = "UNKNOWN"
        dlq_count = initial_dlq
        while time.time() < deadline:
            breaker_state = DynamoCircuitBreaker(breaker_table).state()["state"]
            dlq_count = queue_counts(sqs, dlq_url)["visible"]
            if breaker_state == "OPEN" and dlq_count >= initial_dlq + OUTAGE_DOCUMENTS:
                break
            time.sleep(0.25)
        if breaker_state != "OPEN" or dlq_count < initial_dlq + OUTAGE_DOCUMENTS:
            raise TimeoutError(
                f"Control negativo incompleto: circuit={breaker_state}; DLQ={dlq_count}"
            )
        print(
            f"CONTROL NEGATIVO: circuit={breaker_state}; mapping=Enabled; "
            f"DLQ={dlq_count} (+{dlq_count - initial_dlq}); "
            f"outage_documents={len(outage_keys)}"
        )

        paused = pause(P8_QUEUE, P8_WORKER)
        counts = queue_counts(sqs, queue_url)
        if counts["in_flight"]:
            raise RuntimeError(f"La cola aún tiene mensajes en vuelo tras pausar: {counts}")
        print(f"Mapping pausado antes del backlog: state={paused['state']}; cola={counts}")

        configure_worker(lam, failure_rate=1, time_scale=0.01, quota_scope=f"p8-backlog-{run_id}")
        backlog_upload_started = time.time()
        backlog_keys = upload_documents(s3, run_id, "backlog", paused_documents)
        wait_for_notifications(sqs, queue_url, paused_documents, timeout=180)
        backlog_confirmed_at = time.time()
        retention = int(
            sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["MessageRetentionPeriod"])[
                "Attributes"
            ]["MessageRetentionPeriod"]
        )
        dlq_before_recovery = queue_counts(sqs, dlq_url)["visible"]
        backlog_after_pause = queue_counts(sqs, queue_url)
        age_since_first_upload = int(time.time() - backlog_upload_started)
        age_since_backlog_confirmed = int(time.time() - backlog_confirmed_at)
        dlq_after_pause = queue_counts(sqs, dlq_url)["visible"]
        if backlog_after_pause != {"visible": paused_documents, "in_flight": 0}:
            raise RuntimeError(
                f"El backlog cambió mientras el mapping estaba pausado: {backlog_after_pause}"
            )
        if dlq_after_pause != dlq_before_recovery:
            raise RuntimeError("Aumentó la DLQ con el mapping pausado")
        print(
            f"PAUSA: mensajes pendientes={backlog_after_pause['visible']}; "
            f"in_flight={backlog_after_pause['in_flight']}; "
            f"tiempo desde primera subida={age_since_first_upload}s; "
            f"desde confirmar backlog completo={age_since_backlog_confirmed}s; "
            f"retención={retention}s; DLQ sin incremento"
        )
        # Mantiene la indisponibilidad el tiempo solicitado y verifica que el mapping
        # pausado no consuma ni redirija mensajes a DLQ durante toda la ventana.
        outage_deadline = time.time() + outage_seconds
        next_report = time.time() + 60
        while time.time() < outage_deadline:
            paused_counts = queue_counts(sqs, queue_url)
            current_dlq = queue_counts(sqs, dlq_url)["visible"]
            if paused_counts != {"visible": paused_documents, "in_flight": 0}:
                raise RuntimeError(f"Estado de cola inesperado durante outage: {paused_counts}")
            if current_dlq != dlq_before_recovery:
                raise RuntimeError("Aumentó la DLQ durante el outage con mapping pausado")
            now = time.time()
            if now >= next_report:
                elapsed = outage_seconds - max(0, int(outage_deadline - now))
                print(
                    f"OUTAGE observado {elapsed}s/{outage_seconds}s: "
                    f"visible={paused_counts['visible']}; in_flight=0; DLQ estable={current_dlq}"
                )
                next_report = now + 60
            time.sleep(min(1, max(0, outage_deadline - now)))
        final_paused_counts = queue_counts(sqs, queue_url)
        if final_paused_counts != {"visible": paused_documents, "in_flight": 0}:
            raise RuntimeError(
                f"Estado de cola inesperado al terminar outage: {final_paused_counts}"
            )
        print(
            f"OUTAGE COMPLETADO: duración={outage_seconds}s; "
            f"visible={final_paused_counts['visible']}; in_flight=0; "
            f"DLQ estable={queue_counts(sqs, dlq_url)['visible']}"
        )

        reset_for_experiment(breaker_table)
        configure_worker(lam, failure_rate=0, time_scale=0.01, quota_scope=f"p8-recovery-{run_id}")
        # Deja la pausa lógica en OPEN hasta vencer cooldown; al reanudar, solo una
        # ejecución puede tomar el lease HALF_OPEN y hacer el probe.
        breaker_table.update_item(
            Key={"breaker_id": "embedding-provider"},
            UpdateExpression="SET #state=:open, consecutive_failures=:threshold, open_until_epoch=:until",
            ExpressionAttributeNames={"#state": "state"},
            ExpressionAttributeValues={
                ":open": "OPEN",
                ":threshold": FAILURE_THRESHOLD,
                ":until": int(time.time()) + COOLDOWN_SECONDS,
            },
        )
        time.sleep(COOLDOWN_SECONDS + 1)
        probe_key = backlog_keys[0]
        probe_head = s3.head_object(Bucket=P8_BUCKET, Key=probe_key)
        s3_event = {
            "Records": [
                {
                    "eventSource": "aws:s3",
                    "eventName": "ObjectCreated:Put",
                    "s3": {
                        "bucket": {"name": P8_BUCKET},
                        "object": {"key": probe_key, "eTag": probe_head["ETag"]},
                    },
                }
            ]
        }
        probe_event = {
            "Records": [{"messageId": f"p8-probe-{run_id}", "body": json.dumps(s3_event)}]
        }
        probe_response = lam.invoke(
            FunctionName=P8_WORKER,
            InvocationType="RequestResponse",
            Payload=json.dumps(probe_event).encode("utf-8"),
        )
        probe_payload = json.loads(probe_response["Payload"].read())
        if probe_response.get("FunctionError") or probe_payload.get("processed") != 1:
            raise RuntimeError(f"Probe HALF_OPEN falló: {probe_payload}")
        state = DynamoCircuitBreaker(breaker_table).state()["state"]
        if state != "CLOSED":
            raise RuntimeError(f"El probe no cerró el circuito; estado={state}")
        print(
            f"Probe HALF_OPEN exitoso: circuit={state}; una Lambda invocada; "
            f"backlog en SQS={paused_documents} (el mensaje del probe sigue en cola)"
        )

        resumed = resume(maximum_concurrency=2, queue_name=P8_QUEUE, function_name=P8_WORKER)
        print(
            f"RECUPERACIÓN: mapping reanudado con MaximumConcurrency="
            f"{resumed['maximum_concurrency']} para drenar gradualmente"
        )

        wait_for_completed(dynamodb, sqs, queue_url, backlog_keys, timeout=drain_timeout)
        completed_dlq = queue_counts(sqs, dlq_url)["visible"]
        if completed_dlq != dlq_before_recovery:
            raise RuntimeError("La DLQ aumentó durante la recuperación del backlog")
        lam.update_event_source_mapping(
            UUID=mapping_id, Enabled=True, ScalingConfig={"MaximumConcurrency": SQS_MAX_CONCURRENCY}
        )
        wait_for_mapping(lam, mapping_id, "Enabled")
        print(
            f"RESULTADO: backlog COMPLETED={paused_documents}/{paused_documents}; "
            f"cola={queue_counts(sqs, queue_url)}; "
            f"DLQ durante pausa/recuperación sin incremento; mapping=Enabled"
        )
    finally:
        current = lam.get_function_configuration(FunctionName=P8_WORKER)
        variables = dict(current.get("Environment", {}).get("Variables", {}))
        for key in (
            "LAB_EMBEDDING_FAILURE_RATE",
            "LAB_EMBEDDING_FAILURE_MODE",
            "LAB_EMBEDDING_LATENCY_MS",
            "LAB_EMBEDDING_TIME_SCALE",
            "LAB_EMBEDDING_SEED",
            "LAB_EMBEDDING_QUOTA_SCOPE",
            "LAB_CIRCUIT_FAILURE_THRESHOLD",
            "LAB_CIRCUIT_COOLDOWN_SECONDS",
            "LAB_CIRCUIT_PROBE_LEASE_SECONDS",
        ):
            if key in original_variables:
                variables[key] = original_variables[key]
            else:
                variables.pop(key, None)
        lam.update_function_configuration(
            FunctionName=P8_WORKER, Environment={"Variables": variables}
        )
        reset_for_experiment(breaker_table)
        lam.update_event_source_mapping(
            UUID=mapping_id,
            Enabled=True,
            ScalingConfig={"MaximumConcurrency": original_concurrency},
        )
        wait_for_mapping(lam, mapping_id, "Enabled")


def main() -> int:
    if preflight():
        return 1
    parser = argparse.ArgumentParser(
        description="Práctica P8 de pausa y recuperación del consumidor"
    )
    parser.add_argument("--paused-documents", type=int, default=PAUSED_DOCUMENTS)
    parser.add_argument("--outage-seconds", type=int, default=0)
    parser.add_argument("--drain-timeout-seconds", type=int, default=1200)
    args = parser.parse_args()
    run(
        paused_documents=args.paused_documents,
        outage_seconds=args.outage_seconds,
        drain_timeout=args.drain_timeout_seconds,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
