from uuid import uuid4

import pytest

from ingestion_lab.aws_clients import guard_resource, resource
from ingestion_lab.config import P14_ROUTER
from ingestion_lab.dynamodb_ops import ensure_p14_router_table
from ingestion_lab.index_router import (
    IncompatibleEmbeddingModel,
    RouterConflict,
    activate_index,
    resolve_query_index,
)

pytestmark = pytest.mark.integration


def test_localstack_router_atomically_switches_index_and_model(dynamodb):
    ensure_p14_router_table(dynamodb)
    guard_resource(P14_ROUTER)
    table = resource("dynamodb").Table(P14_ROUTER)
    router_id = f"test-{uuid4().hex}"
    table.put_item(
        Item={
            "router_id": router_id,
            "active_generation": "blue",
            "active_index_name": "blue",
            "embedding_model_version": "model-v1",
        }
    )
    try:
        activate_index(
            table,
            router_id=router_id,
            expected_generation="blue",
            generation="green",
            index_name="green",
            embedding_model_version="model-v2",
            manifest_sha256="manifest-green",
        )
        active, selected = resolve_query_index(
            table,
            {"blue": "blue-db", "green": "green-db"},
            router_id=router_id,
            query_embedding_model_version="model-v2",
        )
        assert (active["active_index_name"], active["embedding_model_version"], selected) == (
            "green",
            "model-v2",
            "green-db",
        )
        with pytest.raises(IncompatibleEmbeddingModel):
            resolve_query_index(
                table,
                {"blue": "blue-db", "green": "green-db"},
                router_id=router_id,
                query_embedding_model_version="model-v1",
            )
        with pytest.raises(RouterConflict):
            activate_index(
                table,
                router_id=router_id,
                expected_generation="blue",
                generation="stale-green",
                index_name="green",
                embedding_model_version="model-v2",
                manifest_sha256="manifest-stale",
            )
    finally:
        table.delete_item(Key={"router_id": router_id})
