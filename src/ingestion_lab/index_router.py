"""Selector atómico del índice y modelo de embedding de consulta para P14."""

from datetime import datetime, timezone

from botocore.exceptions import ClientError


class RouterConflict(RuntimeError):
    """El puntero cambió desde que se leyó; no se aplica una activación obsoleta."""


class IncompatibleEmbeddingModel(RuntimeError):
    """La consulta intenta mezclar un modelo con un índice de otro espacio vectorial."""


def activate_index(
    table,
    *,
    router_id: str,
    expected_generation: str,
    generation: str,
    index_name: str,
    embedding_model_version: str,
    manifest_sha256: str,
) -> dict:
    """Cambia índice y modelo en la misma escritura condicional de DynamoDB."""
    try:
        return table.update_item(
            Key={"router_id": router_id},
            UpdateExpression=(
                "SET active_generation=:generation, active_index_name=:index, "
                "embedding_model_version=:model, manifest_sha256=:manifest, "
                "activated_at=:timestamp"
            ),
            ConditionExpression="active_generation=:expected",
            ExpressionAttributeValues={
                ":generation": generation,
                ":index": index_name,
                ":model": embedding_model_version,
                ":manifest": manifest_sha256,
                ":timestamp": datetime.now(timezone.utc).isoformat(),
                ":expected": expected_generation,
            },
            ReturnValues="ALL_NEW",
        )["Attributes"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise RouterConflict(
                f"El puntero ya no apunta a la generación esperada {expected_generation}"
            ) from exc
        raise


def get_active_index(table, *, router_id: str = "active") -> dict:
    item = table.get_item(Key={"router_id": router_id}, ConsistentRead=True).get("Item")
    if not item or not item.get("active_generation"):
        raise LookupError(f"No hay índice activo para router_id={router_id}")
    return item


def resolve_query_index(
    table,
    indices: dict,
    *,
    query_embedding_model_version: str,
    router_id: str = "active",
):
    """Resuelve juntos el índice y el modelo; rechaza consultas incompatibles."""
    active = get_active_index(table, router_id=router_id)
    active_model = active["embedding_model_version"]
    if query_embedding_model_version != active_model:
        raise IncompatibleEmbeddingModel(
            f"El índice activo usa {active_model}; la consulta usa {query_embedding_model_version}"
        )
    index_name = active["active_index_name"]
    if index_name not in indices:
        raise LookupError(f"No está disponible el índice activo {index_name}")
    return active, indices[index_name]
