"""Simulador determinista de embeddings y cuota compartida para P7.

El estado de cuota vive en una fila DynamoDB compartida por todas las
ejecuciones Lambda. El vector es sintético y no representa semántica real.
"""

import hashlib
import math
import os
import time
from dataclasses import dataclass
from uuid import uuid4

from botocore.exceptions import ClientError

WINDOW_MS = 60_000
VECTOR_DIMENSION = 8
MOCK_VECTOR = "MOCK_VECTOR"
MAX_LATENCY_SAMPLES = 2_000


class MockEmbeddingError(RuntimeError):
    """Error del proveedor simulado, con status HTTP y política de reintento."""

    def __init__(self, status_code: int, message: str, *, retryable: bool):
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable


class MockThrottlingError(MockEmbeddingError):
    def __init__(self, message: str = "Cuota simulada excedida"):
        super().__init__(429, message, retryable=True)


class MockServiceUnavailableError(MockEmbeddingError):
    def __init__(self, message: str = "Servicio de embeddings simulado no disponible"):
        super().__init__(503, message, retryable=True)


class MockRequestTimeoutError(MockEmbeddingError):
    def __init__(self, message: str = "Timeout simulado del proveedor"):
        super().__init__(504, message, retryable=True)


class MockBadRequestError(MockEmbeddingError):
    def __init__(self, message: str = "Petición inválida para el proveedor simulado"):
        super().__init__(400, message, retryable=False)


class InvalidEmbeddingResponseError(RuntimeError):
    """La respuesta simulada no tiene el número o la forma esperada."""


@dataclass(frozen=True)
class EmbeddingConfig:
    latency_ms: int = 2_000
    time_scale: float = 0.05
    requests_per_minute: int = 100
    max_parallel_requests: int = 20
    reservation_lease_seconds: int = 30
    quota_scope: str = "global"
    requests_per_document: int = 5
    max_batch_size: int = 1
    max_batch_payload_bytes: int = 1_000_000
    failure_rate: float = 0.0
    seed: str = "p7-default-seed"
    failure_mode: str = "503"
    wait_for_capacity: bool = True
    outage: bool = False
    outage_from_epoch: int = 0
    outage_until_epoch: int = 0
    latency_spike: bool = False
    latency_spike_rate: float = 1.0
    latency_spike_multiplier: float = 10.0
    partial_response: bool = False
    corrupt_embedding: bool = False

    @classmethod
    def from_environment(cls) -> "EmbeddingConfig":
        return cls(
            latency_ms=int(os.environ.get("LAB_EMBEDDING_LATENCY_MS", "2000")),
            time_scale=float(os.environ.get("LAB_EMBEDDING_TIME_SCALE", "0.05")),
            requests_per_minute=int(os.environ.get("LAB_EMBEDDING_RPM", "100")),
            max_parallel_requests=int(os.environ.get("LAB_EMBEDDING_MAX_PARALLEL", "20")),
            reservation_lease_seconds=int(
                os.environ.get("LAB_EMBEDDING_RESERVATION_LEASE_SECONDS", "30")
            ),
            quota_scope=os.environ.get("LAB_EMBEDDING_QUOTA_SCOPE", "global"),
            requests_per_document=int(os.environ.get("LAB_EMBEDDING_REQUESTS_PER_DOCUMENT", "5")),
            max_batch_size=int(os.environ.get("LAB_EMBEDDING_MAX_BATCH_SIZE", "1")),
            max_batch_payload_bytes=int(
                os.environ.get("LAB_EMBEDDING_MAX_BATCH_PAYLOAD_BYTES", "1000000")
            ),
            failure_rate=float(os.environ.get("LAB_EMBEDDING_FAILURE_RATE", "0")),
            seed=os.environ.get("LAB_EMBEDDING_SEED", "p7-default-seed"),
            failure_mode=os.environ.get("LAB_EMBEDDING_FAILURE_MODE", "503"),
            wait_for_capacity=os.environ.get("LAB_EMBEDDING_WAIT_FOR_CAPACITY", "true").lower()
            == "true",
            outage=os.environ.get("LAB_EMBEDDING_OUTAGE", "false").lower() == "true",
            outage_from_epoch=int(os.environ.get("LAB_EMBEDDING_OUTAGE_FROM_EPOCH", "0")),
            outage_until_epoch=int(os.environ.get("LAB_EMBEDDING_OUTAGE_UNTIL_EPOCH", "0")),
            latency_spike=os.environ.get("LAB_EMBEDDING_LATENCY_SPIKE", "false").lower() == "true",
            latency_spike_rate=float(os.environ.get("LAB_EMBEDDING_LATENCY_SPIKE_RATE", "1")),
            latency_spike_multiplier=float(
                os.environ.get("LAB_EMBEDDING_LATENCY_SPIKE_MULTIPLIER", "10")
            ),
            partial_response=os.environ.get("LAB_EMBEDDING_PARTIAL_RESPONSE", "false").lower()
            == "true",
            corrupt_embedding=os.environ.get("LAB_EMBEDDING_CORRUPT", "false").lower() == "true",
        )

    def validate(self) -> None:
        if self.latency_ms < 0 or self.time_scale <= 0:
            raise ValueError("latency_ms debe ser >= 0 y time_scale > 0")
        if (
            self.requests_per_minute <= 0
            or self.max_parallel_requests <= 0
            or self.reservation_lease_seconds <= 0
        ):
            raise ValueError("RPM y max_parallel_requests deben ser positivos")
        if (
            self.requests_per_document <= 0
            or self.max_batch_size <= 0
            or self.max_batch_payload_bytes <= 0
        ):
            raise ValueError("requests_per_document y max_batch_size deben ser positivos")
        if not 0 <= self.failure_rate <= 1 or not 0 <= self.latency_spike_rate <= 1:
            raise ValueError("failure_rate y latency_spike_rate deben estar entre 0 y 1")
        if self.failure_mode not in {"429", "503", "timeout", "400"}:
            raise ValueError("failure_mode debe ser 429, 503, timeout o 400")
        if self.latency_spike_multiplier < 1:
            raise ValueError("latency_spike_multiplier debe ser >= 1")


def _initial_state(scope: str = "global") -> dict:
    return {
        "scope": scope,
        "revision": 0,
        "request_times_ms": [],
        "in_flight_requests": [],
        "in_flight": 0,
        "max_in_flight": 0,
        "max_actual_rpm": 0,
        "throttled": 0,
        "provider_errors": 0,
        "total_actual_requests": 0,
        "total_idle_ms": 0,
        "latency_samples_ms": [],
    }


class MockEmbeddingService:
    """Mock compartido mediante DynamoDB, con ventana deslizante de 60 segundos.

    `time_scale` acelera conjuntamente latencia y ventana: 0.01 representa
    un minuto simulado en 0.6 segundos reales para experimentos rápidos.
    """

    def __init__(self, table, config: EmbeddingConfig, *, clock_ms=None, sleep=None):
        config.validate()
        self.table = table
        self.config = config
        self.state_key = {"scope": config.quota_scope}
        self.clock_ms = clock_ms or (lambda: int(time.time() * 1000 / config.time_scale))
        self.sleep = sleep or time.sleep

    def reset_metrics(self) -> None:
        item = self._read_state()
        active = self._active_reservations(item, self.clock_ms())
        if active:
            raise RuntimeError("No se pueden reiniciar métricas con peticiones en curso")
        if item.get("revision") is None:
            self._put_initial()
            return
        reset = _initial_state(self.config.quota_scope)
        reset["revision"] = int(item["revision"]) + 1
        self._conditional_put(reset, int(item["revision"]))

    def embed_document(self, content: bytes, processing_id: str) -> dict:
        chunks = [
            hashlib.sha256(content + f"\0chunk:{index}".encode()).digest()
            for index in range(self.config.requests_per_document)
        ]
        vectors = []
        api_requests = 0
        for batch_index, start in enumerate(range(0, len(chunks), self.config.max_batch_size)):
            batch = chunks[start : start + self.config.max_batch_size]
            api_requests += 1
            vectors.extend(self._embed_batch(batch, processing_id, batch_index))
        if len(vectors) != len(chunks):
            raise InvalidEmbeddingResponseError(
                f"Respuesta parcial: esperados={len(chunks)} recibidos={len(vectors)}"
            )
        for vector in vectors:
            if len(vector) != VECTOR_DIMENSION or not all(math.isfinite(value) for value in vector):
                raise InvalidEmbeddingResponseError("Vector con dimensión o valores inválidos")
        return {
            "model": MOCK_VECTOR,
            "chunks": len(chunks),
            "embedding_requests": api_requests,
            "vector_dimension": VECTOR_DIMENSION,
        }

    def _embed_batch(
        self, chunks: list[bytes], processing_id: str, request_index: int
    ) -> list[tuple]:
        if sum(map(len, chunks)) > self.config.max_batch_payload_bytes:
            raise MockBadRequestError("El lote supera max_batch_payload_bytes")
        waited_real_ms, reservation_id = self._reserve_capacity()
        started = time.monotonic()
        error = None
        try:
            latency_ms = self.config.latency_ms
            if self._selected(
                processing_id, request_index, "spike", self.config.latency_spike_rate
            ):
                if self.config.latency_spike:
                    latency_ms = int(latency_ms * self.config.latency_spike_multiplier)
            self.sleep(latency_ms * self.config.time_scale / 1000)
            self._maybe_fail(processing_id, request_index)
            vectors = [_vector(chunk) for chunk in chunks]
            if self.config.partial_response and vectors:
                vectors = vectors[:-1]
            if self.config.corrupt_embedding and vectors:
                vectors[0] = (float("nan"),) + vectors[0][1:]
            return vectors
        except MockEmbeddingError as exc:
            error = exc
            self._record_provider_error(exc.status_code)
            raise
        finally:
            elapsed_ms = max(0, int((time.monotonic() - started) * 1000))
            self._release_capacity(elapsed_ms, waited_real_ms, error, reservation_id)

    def _maybe_fail(self, processing_id: str, request_index: int) -> None:
        now_epoch = int(time.time())
        scheduled_outage = (
            self.config.outage_from_epoch
            and self.config.outage_from_epoch <= now_epoch < self.config.outage_until_epoch
        )
        if self.config.outage or scheduled_outage:
            self._raise_mode("503", "Outage simulada")
        if self._selected(processing_id, request_index, "failure", self.config.failure_rate):
            self._raise_mode(self.config.failure_mode)

    def _raise_mode(self, mode: str, message: str = "Fallo inyectado") -> None:
        if mode == "429":
            raise MockThrottlingError(message)
        if mode == "503":
            raise MockServiceUnavailableError(message)
        if mode == "timeout":
            raise MockRequestTimeoutError(message)
        raise MockBadRequestError(message)

    def _selected(self, processing_id: str, request_index: int, label: str, rate: float) -> bool:
        raw = f"{self.config.seed}:{processing_id}:{request_index}:{label}".encode()
        sample = int(hashlib.sha256(raw).hexdigest()[:12], 16) / 0xFFFFFFFFFFFF
        return sample < rate

    def _reserve_capacity(self) -> tuple[int, str]:
        idle_ms = 0
        reservation_id = uuid4().hex
        lease_ms = int(self.config.reservation_lease_seconds * 1000 / self.config.time_scale)
        for _ in range(10_000):
            now = self.clock_ms()
            result = {}

            def reserve(item):
                recent = [
                    stamp for stamp in item.get("request_times_ms", []) if now - stamp < WINDOW_MS
                ]
                active = self._active_reservations(item, now)
                item["in_flight_requests"] = active
                item["in_flight"] = len(active)
                rpm_full = len(recent) >= self.config.requests_per_minute
                parallel_full = len(active) >= self.config.max_parallel_requests
                if rpm_full or parallel_full:
                    item["request_times_ms"] = recent
                    result["accepted"] = False
                    result["wait_ms"] = (
                        max(1, recent[0] + WINDOW_MS - now) if rpm_full and recent else 1
                    )
                    return
                recent.append(now)
                item["request_times_ms"] = recent
                active.append({"reservation_id": reservation_id, "expires_at_ms": now + lease_ms})
                item["in_flight_requests"] = active
                item["in_flight"] = len(active)
                item["max_in_flight"] = max(item.get("max_in_flight", 0), len(active))
                item["max_actual_rpm"] = max(item.get("max_actual_rpm", 0), len(recent))
                item["total_actual_requests"] = item.get("total_actual_requests", 0) + 1
                result["accepted"] = True

            self._change(reserve)
            if result["accepted"]:
                return idle_ms, reservation_id
            if not self.config.wait_for_capacity:
                self._record_throttle()
                raise MockThrottlingError()
            wait_sim_ms = int(result["wait_ms"])
            wait_real_seconds = max(0.001, wait_sim_ms * self.config.time_scale / 1000)
            idle_ms += int(wait_real_seconds * 1000)
            self.sleep(wait_real_seconds)
        raise TimeoutError("No se obtuvo capacidad simulada tras 10.000 intentos")

    def _release_capacity(
        self,
        latency_ms: int,
        idle_ms: int,
        error: Exception | None,
        reservation_id: str,
    ) -> None:
        def release(item):
            active = [
                entry
                for entry in self._active_reservations(item, self.clock_ms())
                if entry["reservation_id"] != reservation_id
            ]
            item["in_flight_requests"] = active
            item["in_flight"] = len(active)
            item["latency_samples_ms"] = (item.get("latency_samples_ms", []) + [latency_ms])[
                -MAX_LATENCY_SAMPLES:
            ]
            item["total_idle_ms"] = item.get("total_idle_ms", 0) + idle_ms

        self._change(release)

    def _record_provider_error(self, status_code: int) -> None:
        def record(item):
            item["provider_errors"] = item.get("provider_errors", 0) + 1
            if status_code == 429:
                item["throttled"] = item.get("throttled", 0) + 1

        self._change(record)

    def _record_throttle(self) -> None:
        self._change(lambda item: item.__setitem__("throttled", item.get("throttled", 0) + 1))

    def metrics(self) -> dict:
        item = self._read_state()
        now = self.clock_ms()
        recent = [stamp for stamp in item.get("request_times_ms", []) if now - stamp < WINDOW_MS]
        active = self._active_reservations(item, now)
        latencies = sorted(int(value) for value in item.get("latency_samples_ms", []))
        return {
            "actual_rpm": len(recent),
            "max_actual_rpm": int(item.get("max_actual_rpm", 0)),
            "throttled": int(item.get("throttled", 0)),
            "in_flight": len(active),
            "max_in_flight": int(item.get("max_in_flight", 0)),
            "provider_errors": int(item.get("provider_errors", 0)),
            "total_actual_requests": int(item.get("total_actual_requests", 0)),
            "total_idle_ms": int(item.get("total_idle_ms", 0)),
            "latency_p50_ms": _percentile(latencies, 0.50),
            "latency_p95_ms": _percentile(latencies, 0.95),
        }

    @staticmethod
    def _active_reservations(item: dict, now: int) -> list[dict]:
        return [
            reservation
            for reservation in item.get("in_flight_requests", [])
            if int(reservation["expires_at_ms"]) > now
        ]

    def _read_state(self) -> dict:
        return self.table.get_item(Key=self.state_key, ConsistentRead=True).get("Item", {})

    def _put_initial(self) -> None:
        try:
            self.table.put_item(
                Item=_initial_state(self.config.quota_scope),
                ConditionExpression="attribute_not_exists(#scope)",
                ExpressionAttributeNames={"#scope": "scope"},
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise

    def _conditional_put(self, item: dict, expected_revision: int) -> None:
        try:
            self.table.put_item(
                Item=item,
                ConditionExpression="revision = :expected",
                ExpressionAttributeValues={":expected": expected_revision},
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
            raise _ConcurrentUpdate from exc

    def _change(self, mutate) -> None:
        for _ in range(100):
            item = self._read_state()
            if not item:
                self._put_initial()
                continue
            revision = int(item["revision"])
            mutate(item)
            item["revision"] = revision + 1
            try:
                self._conditional_put(item, revision)
                return
            except _ConcurrentUpdate:
                continue
        raise RuntimeError("Demasiada contención al actualizar el estado del mock")


class _ConcurrentUpdate(Exception):
    pass


def _vector(chunk: bytes) -> tuple[float, ...]:
    digest = hashlib.sha256(chunk).digest()
    return tuple(round((digest[index] / 255) * 2 - 1, 6) for index in range(VECTOR_DIMENSION))


def _percentile(values: list[int], percentile: float) -> int:
    if not values:
        return 0
    return values[max(0, math.ceil(percentile * len(values)) - 1)]
