"""Circuit breaker compartido en DynamoDB para la dependencia de embeddings."""

import time
from uuid import uuid4

from botocore.exceptions import ClientError


class CircuitOpenError(RuntimeError):
    """El proveedor está en pausa o ya hay una prueba HALF_OPEN en curso."""


class DynamoCircuitBreaker:
    """Estados CLOSED/OPEN/HALF_OPEN con una sola prueba de recuperación."""

    def __init__(
        self,
        table,
        *,
        breaker_id: str = "embedding-provider",
        failure_threshold: int = 3,
        cooldown_seconds: int = 5,
        probe_lease_seconds: int = 30,
        clock=None,
    ):
        if failure_threshold < 1 or cooldown_seconds < 1 or probe_lease_seconds < 1:
            raise ValueError("threshold, cooldown y probe lease deben ser positivos")
        self.table = table
        self.breaker_id = breaker_id
        self.failure_threshold = failure_threshold
        self.cooldown_seconds = cooldown_seconds
        self.probe_lease_seconds = probe_lease_seconds
        self.clock = clock or time.time

    def _now(self) -> int:
        return int(self.clock())

    def _ensure_item(self, now: int) -> None:
        try:
            self.table.put_item(
                Item={
                    "breaker_id": self.breaker_id,
                    "state": "CLOSED",
                    "consecutive_failures": 0,
                    "updated_at_epoch": now,
                },
                ConditionExpression="attribute_not_exists(breaker_id)",
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise

    def state(self) -> dict:
        self._ensure_item(self._now())
        return self.table.get_item(Key={"breaker_id": self.breaker_id}, ConsistentRead=True)["Item"]

    def before_call(self) -> str | None:
        """Permite la llamada y devuelve token solo para la única prueba HALF_OPEN."""
        now = self._now()
        self._ensure_item(now)
        item = self.table.get_item(Key={"breaker_id": self.breaker_id}, ConsistentRead=True)["Item"]
        state = item["state"]
        if state == "CLOSED":
            return None
        if state == "OPEN" and int(item.get("open_until_epoch", 0)) <= now:
            token = uuid4().hex
            try:
                self.table.update_item(
                    Key={"breaker_id": self.breaker_id},
                    UpdateExpression=(
                        "SET #state=:half, probe_owner=:owner, probe_expires_at_epoch=:expiry, "
                        "updated_at_epoch=:now"
                    ),
                    ConditionExpression="#state=:open AND open_until_epoch <= :now",
                    ExpressionAttributeNames={"#state": "state"},
                    ExpressionAttributeValues={
                        ":half": "HALF_OPEN",
                        ":open": "OPEN",
                        ":owner": token,
                        ":expiry": now + self.probe_lease_seconds,
                        ":now": now,
                    },
                )
                return token
            except ClientError as exc:
                if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                    raise
        elif state == "HALF_OPEN" and int(item.get("probe_expires_at_epoch", 0)) <= now:
            token = uuid4().hex
            try:
                self.table.update_item(
                    Key={"breaker_id": self.breaker_id},
                    UpdateExpression="SET probe_owner=:owner, probe_expires_at_epoch=:expiry, updated_at_epoch=:now",
                    ConditionExpression="#state=:half AND probe_expires_at_epoch <= :now",
                    ExpressionAttributeNames={"#state": "state"},
                    ExpressionAttributeValues={
                        ":half": "HALF_OPEN",
                        ":owner": token,
                        ":expiry": now + self.probe_lease_seconds,
                        ":now": now,
                    },
                )
                return token
            except ClientError as exc:
                if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                    raise
        raise CircuitOpenError(f"Circuit breaker {self.breaker_id} está {state}")

    def record_success(self, probe_token: str | None) -> None:
        now = self._now()
        if probe_token:
            try:
                self.table.update_item(
                    Key={"breaker_id": self.breaker_id},
                    UpdateExpression=(
                        "SET #state=:closed, consecutive_failures=:zero, updated_at_epoch=:now "
                        "REMOVE open_until_epoch, probe_owner, probe_expires_at_epoch"
                    ),
                    ConditionExpression="#state=:half AND probe_owner=:owner",
                    ExpressionAttributeNames={"#state": "state"},
                    ExpressionAttributeValues={
                        ":closed": "CLOSED",
                        ":half": "HALF_OPEN",
                        ":owner": probe_token,
                        ":zero": 0,
                        ":now": now,
                    },
                )
            except ClientError as exc:
                if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                    raise
            return
        try:
            self.table.update_item(
                Key={"breaker_id": self.breaker_id},
                UpdateExpression="SET consecutive_failures=:zero, updated_at_epoch=:now",
                ConditionExpression="#state=:closed",
                ExpressionAttributeNames={"#state": "state"},
                ExpressionAttributeValues={":closed": "CLOSED", ":zero": 0, ":now": now},
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise

    def record_failure(self, probe_token: str | None) -> dict:
        now = self._now()
        if probe_token:
            return self.table.update_item(
                Key={"breaker_id": self.breaker_id},
                UpdateExpression=(
                    "SET #state=:open, consecutive_failures=:threshold, "
                    "open_until_epoch=:until, updated_at_epoch=:now "
                    "REMOVE probe_owner, probe_expires_at_epoch"
                ),
                ConditionExpression="#state=:half AND probe_owner=:owner",
                ExpressionAttributeNames={"#state": "state"},
                ExpressionAttributeValues={
                    ":open": "OPEN",
                    ":half": "HALF_OPEN",
                    ":owner": probe_token,
                    ":threshold": self.failure_threshold,
                    ":until": now + self.cooldown_seconds,
                    ":now": now,
                },
                ReturnValues="ALL_NEW",
            )["Attributes"]

        response = self.table.update_item(
            Key={"breaker_id": self.breaker_id},
            UpdateExpression="SET updated_at_epoch=:now ADD consecutive_failures :one",
            ConditionExpression="#state=:closed",
            ExpressionAttributeNames={"#state": "state"},
            ExpressionAttributeValues={":closed": "CLOSED", ":one": 1, ":now": now},
            ReturnValues="ALL_NEW",
        )
        item = response["Attributes"]
        if int(item["consecutive_failures"]) >= self.failure_threshold:
            try:
                item = self.table.update_item(
                    Key={"breaker_id": self.breaker_id},
                    UpdateExpression="SET #state=:open, open_until_epoch=:until, updated_at_epoch=:now",
                    ConditionExpression="#state=:closed AND consecutive_failures >= :threshold",
                    ExpressionAttributeNames={"#state": "state"},
                    ExpressionAttributeValues={
                        ":closed": "CLOSED",
                        ":open": "OPEN",
                        ":until": now + self.cooldown_seconds,
                        ":now": now,
                        ":threshold": self.failure_threshold,
                    },
                    ReturnValues="ALL_NEW",
                )["Attributes"]
            except ClientError as exc:
                if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                    raise
                item = self.state()
        return item


def reset_for_experiment(table, breaker_id: str = "embedding-provider") -> dict:
    """Reinicia explícitamente el estado del breaker para una práctica local aislada."""
    now = int(time.time())
    return table.update_item(
        Key={"breaker_id": breaker_id},
        UpdateExpression=(
            "SET #state=:closed, consecutive_failures=:zero, updated_at_epoch=:now "
            "REMOVE open_until_epoch, probe_owner, probe_expires_at_epoch"
        ),
        ExpressionAttributeNames={"#state": "state"},
        ExpressionAttributeValues={":closed": "CLOSED", ":zero": 0, ":now": now},
        ReturnValues="ALL_NEW",
    )["Attributes"]
