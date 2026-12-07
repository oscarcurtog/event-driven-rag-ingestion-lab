"""Aprovisionamiento mínimo del ledger DynamoDB local."""

import time

from botocore.exceptions import ClientError

from ingestion_lab.aws_clients import guard_resource
from ingestion_lab.config import (
    CIRCUIT_BREAKER_TABLE,
    DOCUMENT_HEADS,
    EMBEDDING_QUOTA_TABLE,
    INDEX,
    LEDGER,
    P14_ROUTER,
)


def ensure_ledger_table(dynamodb, table_name: str = LEDGER) -> dict:
    guard_resource(table_name)
    try:
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ResourceNotFoundException":
            raise
        dynamodb.create_table(
            TableName=table_name,
            AttributeDefinitions=[{"AttributeName": "processing_id", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "processing_id", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
        )
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    deadline = time.monotonic() + 30
    while description["TableStatus"] != "ACTIVE" and time.monotonic() < deadline:
        time.sleep(0.5)
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    if description["TableStatus"] != "ACTIVE":
        raise TimeoutError(f"DynamoDB no activó la tabla {table_name} a tiempo")
    return {
        "TableName": table_name,
        "TableArn": description["TableArn"],
        "TableStatus": description["TableStatus"],
        "BillingMode": description.get("BillingModeSummary", {}).get(
            "BillingMode", "PAY_PER_REQUEST"
        ),
    }


def ensure_embedding_quota_table(dynamodb, table_name: str = EMBEDDING_QUOTA_TABLE) -> dict:
    """Crea el estado compartido del mock; una fila coordina todas las Lambdas."""
    guard_resource(table_name)
    try:
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ResourceNotFoundException":
            raise
        dynamodb.create_table(
            TableName=table_name,
            AttributeDefinitions=[{"AttributeName": "scope", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "scope", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
        )
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    deadline = time.monotonic() + 30
    while description["TableStatus"] != "ACTIVE" and time.monotonic() < deadline:
        time.sleep(0.5)
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    if description["TableStatus"] != "ACTIVE":
        raise TimeoutError(f"DynamoDB no activó la tabla {table_name} a tiempo")
    return {
        "TableName": table_name,
        "TableArn": description["TableArn"],
        "TableStatus": description["TableStatus"],
        "BillingMode": description.get("BillingModeSummary", {}).get(
            "BillingMode", "PAY_PER_REQUEST"
        ),
    }


def ensure_circuit_breaker_table(dynamodb, table_name: str = CIRCUIT_BREAKER_TABLE) -> dict:
    """Crea el estado compartido del circuit breaker en DynamoDB."""
    guard_resource(table_name)
    try:
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ResourceNotFoundException":
            raise
        dynamodb.create_table(
            TableName=table_name,
            AttributeDefinitions=[{"AttributeName": "breaker_id", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "breaker_id", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
        )
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    deadline = time.monotonic() + 30
    while description["TableStatus"] != "ACTIVE" and time.monotonic() < deadline:
        time.sleep(0.5)
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    if description["TableStatus"] != "ACTIVE":
        raise TimeoutError(f"DynamoDB no activó la tabla {table_name} a tiempo")
    return {
        "TableName": table_name,
        "TableArn": description["TableArn"],
        "TableStatus": description["TableStatus"],
        "BillingMode": description.get("BillingModeSummary", {}).get(
            "BillingMode", "PAY_PER_REQUEST"
        ),
    }


def ensure_document_heads_table(dynamodb, table_name: str = DOCUMENT_HEADS) -> dict:
    """Tabla mínima para el watermark de eventos por documento/key en P9."""
    guard_resource(table_name)
    try:
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ResourceNotFoundException":
            raise
        dynamodb.create_table(
            TableName=table_name,
            AttributeDefinitions=[{"AttributeName": "document_id", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "document_id", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
        )
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    deadline = time.monotonic() + 30
    while description["TableStatus"] != "ACTIVE" and time.monotonic() < deadline:
        time.sleep(0.5)
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    if description["TableStatus"] != "ACTIVE":
        raise TimeoutError(f"DynamoDB no activó la tabla {table_name} a tiempo")
    return {
        "TableName": table_name,
        "TableArn": description["TableArn"],
        "TableStatus": description["TableStatus"],
        "BillingMode": description.get("BillingModeSummary", {}).get(
            "BillingMode", "PAY_PER_REQUEST"
        ),
    }


def ensure_index_table(dynamodb, table_name: str = INDEX) -> dict:
    """Tabla de recibos del índice mock; no almacena vectores."""
    guard_resource(table_name)
    try:
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ResourceNotFoundException":
            raise
        dynamodb.create_table(
            TableName=table_name,
            AttributeDefinitions=[{"AttributeName": "processing_id", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "processing_id", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
        )
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    deadline = time.monotonic() + 30
    while description["TableStatus"] != "ACTIVE" and time.monotonic() < deadline:
        time.sleep(0.5)
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    if description["TableStatus"] != "ACTIVE":
        raise TimeoutError(f"DynamoDB no activó la tabla {table_name} a tiempo")
    return {
        "TableName": table_name,
        "TableArn": description["TableArn"],
        "TableStatus": description["TableStatus"],
        "BillingMode": description.get("BillingModeSummary", {}).get(
            "BillingMode", "PAY_PER_REQUEST"
        ),
    }


def ensure_p14_router_table(dynamodb, table_name: str = P14_ROUTER) -> dict:
    """Tabla aislada para el puntero atómico índice + modelo de P14."""
    guard_resource(table_name)
    try:
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ResourceNotFoundException":
            raise
        dynamodb.create_table(
            TableName=table_name,
            AttributeDefinitions=[{"AttributeName": "router_id", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "router_id", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
        )
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    deadline = time.monotonic() + 30
    while description["TableStatus"] != "ACTIVE" and time.monotonic() < deadline:
        time.sleep(0.5)
        description = dynamodb.describe_table(TableName=table_name)["Table"]
    if description["TableStatus"] != "ACTIVE":
        raise TimeoutError(f"DynamoDB no activó la tabla {table_name} a tiempo")
    return {
        "TableName": table_name,
        "TableArn": description["TableArn"],
        "TableStatus": description["TableStatus"],
        "BillingMode": description.get("BillingModeSummary", {}).get(
            "BillingMode", "PAY_PER_REQUEST"
        ),
    }
