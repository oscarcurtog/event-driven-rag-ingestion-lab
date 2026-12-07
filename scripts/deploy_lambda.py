"""Despliega la Lambda mínima y su Event Source Mapping en LocalStack."""

import json
import sys
import tempfile
import time
import zipfile
from pathlib import Path

from ingestion_lab.aws_clients import assert_localstack, client, guard_resource
from ingestion_lab.config import (
    BUCKET,
    CIRCUIT_BREAKER_TABLE,
    DOCUMENT_HEADS,
    EMBEDDING_QUOTA_TABLE,
    INDEX,
    LAMBDA_TIMEOUT_SECONDS,
    LEDGER,
    LEDGER_LEASE_SECONDS,
    P8_BUCKET,
    P9_BUCKET,
    P11_BUCKET,
    P13_BUCKET,
    PIPELINE_VERSION,
    QUEUE,
    REGION,
    SQS_BATCH_SIZE,
    SQS_MAX_CONCURRENCY,
    SQS_VISIBILITY_TIMEOUT_SECONDS,
    WORKER,
)
from scripts.preflight import ROOT
from scripts.preflight import main as preflight

ROLE = "fundamento-lab-lambda-execution-role"
FUNCTION_TIMEOUT = LAMBDA_TIMEOUT_SECONDS
QUEUE_VISIBILITY = SQS_VISIBILITY_TIMEOUT_SECONDS


def deploy(
    *,
    run_preflight: bool = True,
    function_name: str = WORKER,
    bucket_name: str = BUCKET,
    queue_name: str = QUEUE,
    batch_size: int = SQS_BATCH_SIZE,
    report_batch_item_failures: bool = False,
    batch_window_seconds: int = 0,
    mapping_enabled: bool = True,
    maximum_concurrency: int = SQS_MAX_CONCURRENCY,
    embedding_latency_ms: int = 2000,
    embedding_time_scale: float = 0.05,
    embedding_requests_per_document: int = 5,
    embedding_failure_rate: float = 0.0,
    embedding_seed: str = "p7-default-seed",
    embedding_quota_scope: str = "global",
) -> int:
    if run_preflight and preflight():
        return 1
    assert_localstack()
    if not 1 <= batch_size <= 10:
        raise ValueError("BatchSize debe estar entre 1 y 10 para esta práctica SQS")
    if not 0 <= batch_window_seconds <= 300:
        raise ValueError("La ventana de lote debe estar entre 0 y 300 segundos")
    if not 2 <= maximum_concurrency <= 1000:
        raise ValueError("MaximumConcurrency debe estar entre 2 y 1000")
    if embedding_latency_ms < 0 or embedding_time_scale <= 0:
        raise ValueError("La latencia debe ser no negativa y el time_scale positivo")
    if embedding_requests_per_document < 1:
        raise ValueError("Debe haber al menos una solicitud mock por documento")
    if not 0 <= embedding_failure_rate <= 1:
        raise ValueError("embedding_failure_rate debe estar entre 0 y 1")
    guard_resource(ROLE)
    guard_resource(function_name)
    guard_resource(bucket_name)
    guard_resource(queue_name)
    iam = client("iam")
    lam = client("lambda")
    sqs = client("sqs")

    queue_url = sqs.get_queue_url(QueueName=queue_name)["QueueUrl"]
    queue_arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])[
        "Attributes"
    ]["QueueArn"]
    ledger_arn = f"arn:aws:dynamodb:{REGION}:000000000000:table/{LEDGER}"
    quota_arn = f"arn:aws:dynamodb:{REGION}:000000000000:table/{EMBEDDING_QUOTA_TABLE}"
    circuit_arn = f"arn:aws:dynamodb:{REGION}:000000000000:table/{CIRCUIT_BREAKER_TABLE}"
    heads_arn = f"arn:aws:dynamodb:{REGION}:000000000000:table/{DOCUMENT_HEADS}"
    index_arn = f"arn:aws:dynamodb:{REGION}:000000000000:table/{INDEX}"
    sqs.set_queue_attributes(
        QueueUrl=queue_url,
        Attributes={"VisibilityTimeout": str(QUEUE_VISIBILITY)},
    )

    try:
        role_arn = iam.get_role(RoleName=ROLE)["Role"]["Arn"]
    except iam.exceptions.NoSuchEntityException:
        role = iam.create_role(
            RoleName=ROLE,
            AssumeRolePolicyDocument=json.dumps(
                {
                    "Version": "2012-10-17",
                    "Statement": [
                        {
                            "Effect": "Allow",
                            "Principal": {"Service": "lambda.amazonaws.com"},
                            "Action": "sts:AssumeRole",
                        }
                    ],
                }
            ),
        )
        role_arn = role["Role"]["Arn"]
    iam.put_role_policy(
        RoleName=ROLE,
        PolicyName="fundamento-lab-worker-access",
        PolicyDocument=json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": [
                            "sqs:ReceiveMessage",
                            "sqs:DeleteMessage",
                            "sqs:GetQueueAttributes",
                        ],
                        "Resource": [
                            f"arn:aws:sqs:{REGION}:000000000000:fundamento-lab-p8-*",
                            f"arn:aws:sqs:{REGION}:000000000000:fundamento-lab-p13-*",
                            queue_arn,
                        ],
                    },
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetObject"],
                        "Resource": [
                            f"arn:aws:s3:::{BUCKET}/*",
                            f"arn:aws:s3:::{P8_BUCKET}/*",
                            f"arn:aws:s3:::{P9_BUCKET}/*",
                            f"arn:aws:s3:::{P11_BUCKET}/*",
                            f"arn:aws:s3:::{P13_BUCKET}/*",
                        ],
                    },
                    {
                        "Effect": "Allow",
                        "Action": ["dynamodb:GetItem", "dynamodb:UpdateItem"],
                        "Resource": ledger_arn,
                    },
                    {
                        "Effect": "Allow",
                        "Action": ["dynamodb:GetItem", "dynamodb:PutItem"],
                        "Resource": quota_arn,
                    },
                    {
                        "Effect": "Allow",
                        "Action": ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem"],
                        "Resource": circuit_arn,
                    },
                    {
                        "Effect": "Allow",
                        "Action": ["dynamodb:GetItem", "dynamodb:UpdateItem"],
                        "Resource": heads_arn,
                    },
                    {
                        "Effect": "Allow",
                        "Action": ["dynamodb:GetItem", "dynamodb:PutItem"],
                        "Resource": index_arn,
                    },
                ],
            }
        ),
    )
    time.sleep(1)  # da tiempo al emulador a propagar el role recién creado

    with tempfile.TemporaryDirectory(prefix="fundamento-lambda-") as tmp:
        archive = Path(tmp) / "worker.zip"
        with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as bundle:
            bundle.write(ROOT / "lambda/worker.py", arcname="lambda_function.py")
            for module in (
                "__init__.py",
                "aws_clients.py",
                "config.py",
                "identifiers.py",
                "ledger.py",
                "mock_embedding.py",
                "circuit_breaker.py",
                "version_order.py",
                "observability.py",
            ):
                bundle.write(
                    ROOT / "src/ingestion_lab" / module,
                    arcname=f"ingestion_lab/{module}",
                )
        code = archive.read_bytes()
        environment = {
            "Variables": {
                "LAB_ENDPOINT_URL": "http://localhost.localstack.cloud:4566",
                "LAB_REGION": REGION,
                "LAB_BUCKET": bucket_name,
                "LAB_LEDGER_TABLE": LEDGER,
                "LAB_PIPELINE_VERSION": PIPELINE_VERSION,
                "LAB_LEDGER_LEASE_SECONDS": str(LEDGER_LEASE_SECONDS),
                "LAB_EMBEDDING_QUOTA_TABLE": EMBEDDING_QUOTA_TABLE,
                "LAB_CIRCUIT_BREAKER_TABLE": CIRCUIT_BREAKER_TABLE,
                "LAB_DOCUMENT_HEADS_TABLE": DOCUMENT_HEADS,
                "LAB_INDEX_TABLE": INDEX,
                "LAB_CIRCUIT_FAILURE_THRESHOLD": "3",
                "LAB_CIRCUIT_COOLDOWN_SECONDS": "5",
                "LAB_CIRCUIT_PROBE_LEASE_SECONDS": "30",
                "LAB_EMBEDDING_LATENCY_MS": str(embedding_latency_ms),
                "LAB_EMBEDDING_TIME_SCALE": str(embedding_time_scale),
                "LAB_EMBEDDING_RPM": "100",
                "LAB_EMBEDDING_MAX_PARALLEL": "20",
                "LAB_EMBEDDING_REQUESTS_PER_DOCUMENT": str(embedding_requests_per_document),
                "LAB_EMBEDDING_MAX_BATCH_SIZE": "1",
                "LAB_EMBEDDING_FAILURE_RATE": str(embedding_failure_rate),
                "LAB_EMBEDDING_SEED": embedding_seed,
                "LAB_EMBEDDING_QUOTA_SCOPE": embedding_quota_scope,
                "LAB_EMBEDDING_WAIT_FOR_CAPACITY": "true",
                "LAB_REPORT_BATCH_ITEM_FAILURES": str(report_batch_item_failures).lower(),
            }
        }
        try:
            function = lam.create_function(
                FunctionName=function_name,
                Runtime="python3.12",
                Role=role_arn,
                Handler="lambda_function.handler",
                Code={"ZipFile": code},
                Timeout=FUNCTION_TIMEOUT,
                Environment=environment,
                Architectures=["arm64"],
                Publish=True,
            )
        except lam.exceptions.ResourceConflictException:
            function = lam.update_function_code(FunctionName=function_name, ZipFile=code)
            deadline = time.time() + 30
            while time.time() < deadline:
                config = lam.get_function_configuration(FunctionName=function_name)
                if config.get("LastUpdateStatus") == "Successful":
                    break
                if config.get("LastUpdateStatus") == "Failed":
                    raise RuntimeError("LocalStack falló al actualizar el código Lambda")
                time.sleep(1)
            else:
                raise TimeoutError("Lambda no terminó de actualizar su código")
            lam.update_function_configuration(
                FunctionName=function_name,
                Runtime="python3.12",
                Role=role_arn,
                Handler="lambda_function.handler",
                Timeout=FUNCTION_TIMEOUT,
                Environment=environment,
            )
            deadline = time.time() + 30
            while time.time() < deadline:
                config = lam.get_function_configuration(FunctionName=function_name)
                if config.get("LastUpdateStatus") == "Successful":
                    break
                if config.get("LastUpdateStatus") == "Failed":
                    raise RuntimeError("LocalStack falló al actualizar la configuración Lambda")
                time.sleep(1)
            else:
                raise TimeoutError("Lambda no terminó de actualizar su configuración")
    function_arn = function["FunctionArn"]
    time.sleep(2)

    mappings = lam.list_event_source_mappings(FunctionName=function_name, EventSourceArn=queue_arn)[
        "EventSourceMappings"
    ]
    if mappings:
        mapping = mappings[0]
        mapping_id = mapping["UUID"]
    else:
        mapping = lam.create_event_source_mapping(
            EventSourceArn=queue_arn,
            FunctionName=function_name,
            Enabled=mapping_enabled,
            BatchSize=batch_size,
            MaximumBatchingWindowInSeconds=batch_window_seconds,
            FunctionResponseTypes=(
                ["ReportBatchItemFailures"] if report_batch_item_failures else []
            ),
        )
        mapping_id = mapping["UUID"]
    lam.update_event_source_mapping(
        UUID=mapping_id,
        Enabled=mapping_enabled,
        BatchSize=batch_size,
        MaximumBatchingWindowInSeconds=batch_window_seconds,
        FunctionResponseTypes=(["ReportBatchItemFailures"] if report_batch_item_failures else []),
        ScalingConfig={"MaximumConcurrency": maximum_concurrency},
    )

    print(f"Lambda={function_name} ARN={function_arn}")
    print(
        f"EventSourceMapping UUID={mapping_id}; BatchSize={batch_size}; "
        f"MaximumConcurrency={maximum_concurrency}; "
        f"ReportBatchItemFailures={report_batch_item_failures}; Enabled={mapping_enabled}"
    )
    print(f"Function timeout={FUNCTION_TIMEOUT}s; SQS VisibilityTimeout={QUEUE_VISIBILITY}s")
    print("Runtime endpoint=http://localhost.localstack.cloud:4566; architecture=arm64")
    return 0


def main() -> int:
    return deploy()


if __name__ == "__main__":
    sys.exit(main())
