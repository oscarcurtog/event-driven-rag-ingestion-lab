"""Ejecuta explícitamente el baseline P13 de 1.000 PDFs sintéticos en LocalStack."""

import argparse
import csv
import json
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from ingestion_lab.aws_clients import assert_localstack, client, guard_resource, resource
from ingestion_lab.config import (
    INDEX,
    LEDGER,
    P13_BATCH_SIZE,
    P13_BUCKET,
    P13_DLQ,
    P13_QUEUE,
    P13_WORKER,
    SQS_MAX_CONCURRENCY,
)
from scripts.deploy_lambda import deploy
from scripts.generate_docs import generate_documents
from scripts.preflight import main as preflight
from scripts.upload_docs import upload_manifest

ROOT = Path(__file__).resolve().parents[1]
EXPERIMENTS = ROOT / "docs" / "experiments"
POLL_SECONDS = 2


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def queue_counts(sqs, queue_name: str) -> dict:
    url = sqs.get_queue_url(QueueName=queue_name)["QueueUrl"]
    attrs = sqs.get_queue_attributes(
        QueueUrl=url,
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    return {
        "visible_approx": int(attrs.get("ApproximateNumberOfMessages", 0)),
        "in_flight_approx": int(attrs.get("ApproximateNumberOfMessagesNotVisible", 0)),
    }


def drain_s3_test_events(sqs, queue_name: str) -> int:
    """Retira solo el control-plane TestEvent que S3 emite al configurar notificaciones."""
    guard_resource(queue_name)
    url = sqs.get_queue_url(QueueName=queue_name)["QueueUrl"]
    removed = 0
    while True:
        messages = sqs.receive_message(
            QueueUrl=url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=1,
            VisibilityTimeout=5,
        ).get("Messages", [])
        if not messages:
            return removed
        test_events, unexpected = [], []
        for message in messages:
            try:
                body = json.loads(message["Body"])
            except (KeyError, json.JSONDecodeError):
                unexpected.append(message)
                continue
            if (
                body.get("Service") == "Amazon S3"
                and body.get("Event") == "s3:TestEvent"
                and body.get("Bucket") == P13_BUCKET
            ):
                test_events.append(message)
            else:
                unexpected.append(message)
        for message in unexpected:
            sqs.change_message_visibility(
                QueueUrl=url, ReceiptHandle=message["ReceiptHandle"], VisibilityTimeout=0
            )
        if unexpected:
            raise RuntimeError(
                f"Cola P13 contiene {len(unexpected)} mensaje(s) que no son S3 TestEvent; "
                "se dejaron visibles y no se borraron"
            )
        for message in test_events:
            sqs.delete_message(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"])
            removed += 1


def scan_table(table) -> list[dict]:
    items = []
    response = table.scan(ConsistentRead=True)
    items.extend(response.get("Items", []))
    while response.get("LastEvaluatedKey"):
        response = table.scan(ExclusiveStartKey=response["LastEvaluatedKey"], ConsistentRead=True)
        items.extend(response.get("Items", []))
    return items


def run_id_from_time(start: datetime) -> str:
    return f"{start.strftime('%Y%m%dT%H%M%SZ')}-{uuid4().hex[:6]}"


def report_paths(start: datetime, run_id: str, count: int) -> tuple[Path, Path]:
    stamp = start.strftime("%Y%m%dT%H%M%SZ")
    return (
        EXPERIMENTS / f"LOAD_{count}_{stamp}_{run_id}.md",
        EXPERIMENTS / f"LOAD_{count}_{stamp}_{run_id}_manifest.csv",
    )


def write_report(path: Path, report: dict, manifest: list[dict], manifest_path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    if not manifest_path.exists():
        with manifest_path.open("w", newline="") as handle:
            csv.writer(handle).writerow(["document_id", "bucket_key", "size_bytes", "sha256"])
    counts = report.get("counts", {})
    lines = [
        f"# P13 — Load test baseline ({report['run_id']})",
        "",
        f"- Estado: **{report['status']}**",
        f"- Inicio: {report.get('started_at', 'no iniciado')}",
        f"- Fin: {report.get('finished_at', 'no finalizado')}",
        f"- Seed: `{report['seed']}`; PDF sintético: {report['size_bytes']} bytes",
        f"- Recursos: bucket `{P13_BUCKET}`, queue `{P13_QUEUE}`, DLQ `{P13_DLQ}`, worker `{P13_WORKER}`",
        f"- Configuración: `BatchSize={P13_BATCH_SIZE}`, `MaximumConcurrency={SQS_MAX_CONCURRENCY}`",
        f"- Manifest SHA-256: [{manifest_path.name}]({manifest_path.name}) ({len(manifest)} filas)",
        "",
        "## Balance observado",
        "",
        "| Medida | Resultado |",
        "|---|---:|",
    ]
    for label, key in (
        ("PDFs generados", "generated"),
        ("Subidas S3 correctas", "uploaded"),
        ("Objetos S3 del run", "objects"),
        ("Mensajes visibles antes de habilitar Lambda (aprox.)", "events_visible_before_worker"),
        ("Procesamientos únicos", "unique_jobs"),
        ("Ledger COMPLETED", "completed"),
        ("Recibos de índice mock", "indexed_receipts"),
        ("Inicios observados en logs Lambda", "worker_started_logs"),
        ("Duplicados omitidos", "duplicates_skipped"),
        ("Fallos en ledger", "failed"),
        ("Mensajes visibles en DLQ", "dlq_visible"),
    ):
        lines.append(f"| {label} | {counts.get(key, 'N/A')} |")
    lines += [
        f"| Requests de embeddings mock | {counts.get('embedding_requests', 'N/A')} |",
        f"| Máximo de solicitudes mock en vuelo | {counts.get('max_embedding_in_flight_observed', 'N/A')} |",
    ]
    lag = report.get("lag_seconds", {})
    lines += [
        "",
        "## Retraso end-to-end",
        "",
        f"Muestras: {lag.get('samples', 0)}; p50: {lag.get('p50', 'N/A')} s; "
        f"p95: {lag.get('p95', 'N/A')} s; máximo: {lag.get('max', 'N/A')} s.",
        "Se calcula desde el LastModified de S3 hasta `indexed_at` del recibo mock.",
        "",
        "## Límites",
        "",
        "Prueba local en LocalStack, con embeddings deterministas y acelerados. No mide ni "
        "predice rendimiento, coste o cuotas de AWS real. SQS publica contadores aproximados; "
        "el ledger y los recibos se consultaron mediante Scan consistente por tabla, no como "
        "snapshot transaccional entre servicios.",
        "",
        f"Salida JSON resumida: `{json.dumps(report, sort_keys=True)}`",
        "",
    ]
    path.write_text("\n".join(lines))


def fetch_worker_logs(logs, start_ms: int) -> list[dict]:
    group = f"/aws/lambda/{P13_WORKER}"
    events = []
    try:
        response = logs.filter_log_events(logGroupName=group, startTime=start_ms)
    except logs.exceptions.ResourceNotFoundException:
        return []
    events.extend(response.get("events", []))
    while response.get("nextToken"):
        response = logs.filter_log_events(
            logGroupName=group, startTime=start_ms, nextToken=response["nextToken"]
        )
        events.extend(response.get("events", []))
    parsed = []
    for event in events:
        try:
            parsed.append(json.loads(event["message"]))
        except (KeyError, json.JSONDecodeError):
            continue
    return parsed


def run(count: int, seed: str, size_bytes: int, timeout_seconds: int) -> tuple[int, dict]:
    start = now_utc()
    run_id = run_id_from_time(start)
    report_file, manifest_file = report_paths(start, run_id, count)
    report = {
        "run_id": run_id,
        "seed": seed,
        "size_bytes": size_bytes,
        "status": "RUNNING",
        "started_at": start.isoformat(),
        "counts": {},
        "configuration": {
            "batch_size": P13_BATCH_SIZE,
            "maximum_concurrency": SQS_MAX_CONCURRENCY,
            "lambda_timeout_seconds": 5,
            "embedding_latency_ms": 20,
            "embedding_time_scale": 0.01,
            "embedding_requests_per_document": 5,
            "embedding_rpm_limit": 100,
            "embedding_quota_scope": f"p13-{run_id}",
        },
    }
    manifest: list[dict] = []
    mapping_id = None
    sqs, s3, lam, ddb, logs = (
        client("sqs"),
        client("s3"),
        client("lambda"),
        resource("dynamodb"),
        client("logs"),
    )
    test_events_removed = drain_s3_test_events(sqs, P13_QUEUE)
    report["counts"]["s3_control_test_events_removed"] = test_events_removed
    source_before = queue_counts(sqs, P13_QUEUE)
    dlq_before = queue_counts(sqs, P13_DLQ)
    if any(source_before.values()) or any(dlq_before.values()):
        raise RuntimeError(
            f"P13 queues must be empty; source={source_before}, dlq={dlq_before}. "
            "Inspect existing messages; this script never purges them."
        )
    prefix = f"incoming/{run_id}/"
    existing = list(s3.get_paginator("list_objects_v2").paginate(Bucket=P13_BUCKET, Prefix=prefix))
    if any(page.get("Contents") for page in existing):
        raise RuntimeError(f"El prefijo del run ya existe: {prefix}")

    deploy(
        run_preflight=False,
        function_name=P13_WORKER,
        bucket_name=P13_BUCKET,
        queue_name=P13_QUEUE,
        batch_size=P13_BATCH_SIZE,
        mapping_enabled=False,
        maximum_concurrency=SQS_MAX_CONCURRENCY,
        embedding_latency_ms=20,
        embedding_time_scale=0.01,
        embedding_requests_per_document=5,
        embedding_failure_rate=0,
        embedding_seed=seed,
        embedding_quota_scope=f"p13-{run_id}",
    )
    mappings = lam.list_event_source_mappings(FunctionName=P13_WORKER)["EventSourceMappings"]
    if len(mappings) != 1:
        raise RuntimeError(f"Se esperaba un Event Source Mapping P13; encontrados={len(mappings)}")
    mapping_id = mappings[0]["UUID"]
    mapping = lam.get_event_source_mapping(UUID=mapping_id)
    if int(mapping.get("BatchSize", 0)) != P13_BATCH_SIZE:
        raise RuntimeError(f"BatchSize inesperado en mapping P13: {mapping}")
    if int(mapping.get("ScalingConfig", {}).get("MaximumConcurrency", 0)) != SQS_MAX_CONCURRENCY:
        raise RuntimeError(f"MaximumConcurrency inesperada en mapping P13: {mapping}")

    try:
        with tempfile.TemporaryDirectory(prefix="fundamento-p13-") as temp_dir:
            manifest = generate_documents(
                Path(temp_dir), run_id=run_id, count=count, seed=seed, size_bytes=size_bytes
            )
            with manifest_file.open("w", newline="") as handle:
                writer = csv.DictWriter(
                    handle, fieldnames=["document_id", "bucket_key", "size_bytes", "sha256"]
                )
                writer.writeheader()
                for item in manifest:
                    writer.writerow({key: item[key] for key in writer.fieldnames})
            report["counts"]["generated"] = len(manifest)
            report["uploaded_at"] = now_utc().isoformat()
            uploaded = upload_manifest(s3, P13_BUCKET, manifest)
            report["counts"]["uploaded"] = len(uploaded)

        # Espera que los eventos de los PUTs lleguen antes de activar el consumidor.
        deadline = time.monotonic() + 90
        source_ready = queue_counts(sqs, P13_QUEUE)
        while source_ready["visible_approx"] < count and time.monotonic() < deadline:
            time.sleep(1)
            source_ready = queue_counts(sqs, P13_QUEUE)
        report["counts"]["events_visible_before_worker"] = source_ready["visible_approx"]
        objects = [
            item
            for page in s3.get_paginator("list_objects_v2").paginate(
                Bucket=P13_BUCKET, Prefix=prefix
            )
            for item in page.get("Contents", [])
        ]
        report["counts"]["objects"] = len(objects)
        if len(objects) != count or source_ready["visible_approx"] != count:
            raise RuntimeError(
                f"Carga no balanceada antes del mapping: s3={len(objects)} "
                f"sqs_visible_approx={source_ready['visible_approx']} esperado={count}"
            )

        start_ms = int(start.timestamp() * 1000)
        lam.update_event_source_mapping(UUID=mapping_id, Enabled=True)
        deadline = time.monotonic() + timeout_seconds
        last_progress = 0.0
        ledger_table, index_table = ddb.Table(LEDGER), ddb.Table(INDEX)
        while time.monotonic() < deadline:
            ledger_rows = [
                row
                for row in scan_table(ledger_table)
                if row.get("bucket") == P13_BUCKET and row.get("key", "").startswith(prefix)
            ]
            index_rows = [
                row
                for row in scan_table(index_table)
                if row.get("bucket") == P13_BUCKET and row.get("key", "").startswith(prefix)
            ]
            source_counts = queue_counts(sqs, P13_QUEUE)
            dead_counts = queue_counts(sqs, P13_DLQ)
            completed = sum(row.get("status") == "COMPLETED" for row in ledger_rows)
            if time.monotonic() - last_progress >= 10:
                print(
                    f"Progreso ledger={len(ledger_rows)}/{count} completed={completed} "
                    f"receipts={len(index_rows)} visible={source_counts['visible_approx']} "
                    f"in_flight={source_counts['in_flight_approx']} dlq={dead_counts['visible_approx']}",
                    flush=True,
                )
                last_progress = time.monotonic()
            if (
                completed == count
                and len(index_rows) == count
                and source_counts["visible_approx"] == 0
                and source_counts["in_flight_approx"] == 0
            ):
                break
            terminal = sum(
                row.get("status") in {"COMPLETED", "RETRYABLE", "FAILED_PERMANENT"}
                for row in ledger_rows
            )
            if terminal >= count and not any(source_counts.values()):
                break
            time.sleep(POLL_SECONDS)

        ledger_rows = [
            row
            for row in scan_table(ledger_table)
            if row.get("bucket") == P13_BUCKET and row.get("key", "").startswith(prefix)
        ]
        index_rows = [
            row
            for row in scan_table(index_table)
            if row.get("bucket") == P13_BUCKET and row.get("key", "").startswith(prefix)
        ]
        source_counts = queue_counts(sqs, P13_QUEUE)
        dead_counts = queue_counts(sqs, P13_DLQ)
        parsed_logs = fetch_worker_logs(logs, start_ms)
        statuses = [item.get("status") for item in parsed_logs]
        completed_logs = [
            item for item in parsed_logs if item.get("status") == "processing_completed"
        ]
        embedding_requests = sum(int(item.get("embedding_requests", 0)) for item in completed_logs)
        parallel_samples = [
            int(item.get("embedding_metrics", {}).get("max_in_flight", 0))
            for item in completed_logs
        ]
        report["counts"].update(
            {
                "unique_jobs": len({row.get("processing_id") for row in ledger_rows}),
                "completed": sum(row.get("status") == "COMPLETED" for row in ledger_rows),
                "indexed_receipts": len(index_rows),
                "worker_started_logs": statuses.count("processing_started"),
                "duplicates_skipped": statuses.count("duplicate_completed"),
                "failed": sum(
                    row.get("status") in {"RETRYABLE", "FAILED_PERMANENT"} for row in ledger_rows
                ),
                "embedding_requests": embedding_requests,
                "max_embedding_in_flight_observed": max(parallel_samples, default=0),
                "dlq_visible": dead_counts["visible_approx"],
                "sqs_final": source_counts,
            }
        )
        source_by_key = {item["Key"]: item["LastModified"] for item in objects}
        lag_values = []
        for receipt in index_rows:
            modified = source_by_key.get(receipt.get("key"))
            indexed_at = receipt.get("indexed_at")
            if modified and indexed_at:
                indexed = datetime.fromisoformat(indexed_at.replace("Z", "+00:00"))
                lag_values.append(max(0.0, (indexed - modified).total_seconds()))
        lag_values.sort()

        def percentile(fraction: float) -> float | None:
            if not lag_values:
                return None
            index = min(len(lag_values) - 1, int((len(lag_values) - 1) * fraction))
            return round(lag_values[index], 3)

        report["lag_seconds"] = {
            "samples": len(lag_values),
            "p50": percentile(0.50),
            "p95": percentile(0.95),
            "max": round(max(lag_values), 3) if lag_values else None,
        }
        report["log_event_counts"] = {
            status: statuses.count(status)
            for status in (
                "processing_started",
                "processing_completed",
                "processing_failed",
                "duplicate_completed",
            )
        }
        report["finished_at"] = now_utc().isoformat()
        report["status"] = (
            "PASS"
            if report["counts"]["completed"] == count
            and report["counts"]["indexed_receipts"] == count
            and report["counts"]["dlq_visible"] == 0
            and report["counts"]["worker_started_logs"] == count
            and report["log_event_counts"]["processing_completed"] == count
            and report["counts"]["embedding_requests"] == count * 5
            and report["counts"]["max_embedding_in_flight_observed"] <= 20
            and not any(source_counts.values())
            else "FAIL"
        )
        return (0 if report["status"] == "PASS" else 1), report
    except Exception as exc:
        report["status"] = "FAIL"
        report["error_type"] = type(exc).__name__
        report["finished_at"] = now_utc().isoformat()
        if mapping_id:
            try:
                lam.update_event_source_mapping(UUID=mapping_id, Enabled=False)
                report["mapping_paused_after_failure"] = True
            except Exception as pause_exc:
                report["mapping_paused_after_failure"] = False
                report["mapping_pause_error_type"] = type(pause_exc).__name__
        return 1, report
    finally:
        # Dejar habilitado solo el mapping aislado P13; la cola principal no se toca.
        report.setdefault("finished_at", now_utc().isoformat())
        write_report(report_file, report, manifest, manifest_file)
        print(f"Reporte={report_file}")
        print(f"Manifest={manifest_file}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--seed", required=True)
    parser.add_argument("--size-bytes", type=int, default=1024)
    parser.add_argument("--timeout-seconds", type=int, default=900)
    args = parser.parse_args()
    if not 1 <= args.count <= 10_000:
        parser.error("--count debe estar entre 1 y 10.000")
    if args.timeout_seconds < 30:
        parser.error("--timeout-seconds debe ser al menos 30")
    if preflight():
        return 1
    assert_localstack()
    try:
        result, report = run(args.count, args.seed, args.size_bytes, args.timeout_seconds)
    except Exception as exc:
        print(f"ERROR run_load_test: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2, sort_keys=True))
    return result


if __name__ == "__main__":
    sys.exit(main())
