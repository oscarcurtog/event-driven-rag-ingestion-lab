import pytest
from botocore.exceptions import ClientError

from ingestion_lab.index_router import (
    IncompatibleEmbeddingModel,
    RouterConflict,
    activate_index,
    resolve_query_index,
)


class FakeRouter:
    def __init__(self, item):
        self.item = item

    def get_item(self, **_kwargs):
        return {"Item": self.item}

    def update_item(self, **kwargs):
        values = kwargs["ExpressionAttributeValues"]
        if self.item["active_generation"] != values[":expected"]:
            error = {"Error": {"Code": "ConditionalCheckFailedException"}}
            raise ClientError(error, "UpdateItem")
        self.item.update(
            {
                "active_generation": values[":generation"],
                "active_index_name": values[":index"],
                "embedding_model_version": values[":model"],
                "manifest_sha256": values[":manifest"],
            }
        )
        return {"Attributes": self.item}


def test_activation_changes_index_and_query_model_together():
    table = FakeRouter(
        {
            "router_id": "active",
            "active_generation": "blue-1",
            "active_index_name": "blue",
            "embedding_model_version": "model-v1",
        }
    )

    active = activate_index(
        table,
        router_id="active",
        expected_generation="blue-1",
        generation="green-1",
        index_name="green",
        embedding_model_version="model-v2",
        manifest_sha256="manifest-green",
    )

    assert active["active_index_name"] == "green"
    assert active["embedding_model_version"] == "model-v2"
    pointer, index = resolve_query_index(
        table, {"blue": object(), "green": object()}, query_embedding_model_version="model-v2"
    )
    assert pointer["active_generation"] == "green-1"
    assert index is not None
    with pytest.raises(IncompatibleEmbeddingModel):
        resolve_query_index(
            table, {"blue": object(), "green": object()}, query_embedding_model_version="model-v1"
        )


def test_stale_activation_is_rejected_by_generation_cas():
    table = FakeRouter(
        {
            "router_id": "active",
            "active_generation": "green-2",
            "active_index_name": "green",
            "embedding_model_version": "model-v2",
        }
    )
    with pytest.raises(RouterConflict):
        activate_index(
            table,
            router_id="active",
            expected_generation="blue-1",
            generation="green-stale",
            index_name="green",
            embedding_model_version="model-v2",
            manifest_sha256="manifest",
        )
