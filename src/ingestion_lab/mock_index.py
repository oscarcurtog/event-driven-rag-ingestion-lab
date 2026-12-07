"""Índice local de chunks; la versión visible se decide en DynamoDB, no aquí."""

import hashlib
import json
import sqlite3


class MockIndex:
    def __init__(self, path):
        self.path = str(path)
        with self._connect() as connection:
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS chunks (
                    document_id TEXT NOT NULL,
                    version_id TEXT NOT NULL,
                    chunk_id TEXT NOT NULL,
                    content_sha256 TEXT NOT NULL,
                    embedding_json TEXT NOT NULL,
                    PRIMARY KEY (document_id, version_id, chunk_id)
                )
                """
            )

    def _connect(self):
        return sqlite3.connect(self.path)

    def add_chunk(
        self,
        *,
        document_id: str,
        version_id: str,
        chunk_id: str,
        content_sha256: str,
        embedding_model_version: str = "MOCK_VECTOR",
    ) -> bool:
        """Inserta idempotentemente una fila y vector sintético determinista."""
        seed = hashlib.sha256(
            f"{content_sha256}:{chunk_id}:{embedding_model_version}".encode()
        ).digest()
        vector = [round(byte / 255, 6) for byte in seed[:8]]
        with self._connect() as connection:
            cursor = connection.execute(
                "INSERT OR IGNORE INTO chunks "
                "(document_id, version_id, chunk_id, content_sha256, embedding_json) "
                "VALUES (?, ?, ?, ?, ?)",
                (document_id, version_id, chunk_id, content_sha256, json.dumps(vector)),
            )
            return cursor.rowcount == 1

    def count_chunks(self, document_id: str, version_id: str) -> int:
        with self._connect() as connection:
            return connection.execute(
                "SELECT COUNT(*) FROM chunks WHERE document_id=? AND version_id=?",
                (document_id, version_id),
            ).fetchone()[0]

    def query_version(self, *, document_id: str, version_id: str) -> list[dict]:
        """Devuelve los chunks de una versión; el router decide qué índice consultar."""
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT chunk_id, content_sha256, embedding_json FROM chunks "
                "WHERE document_id=? AND version_id=? ORDER BY chunk_id",
                (document_id, version_id),
            ).fetchall()
        return [
            {
                "document_id": document_id,
                "version_id": version_id,
                "chunk_id": chunk_id,
                "content_sha256": content_sha,
                "embedding": json.loads(embedding),
            }
            for chunk_id, content_sha, embedding in rows
        ]

    def delete_document(self, *, document_id: str) -> int:
        """Elimina del índice mock todas las versiones del documento indicado."""
        with self._connect() as connection:
            cursor = connection.execute("DELETE FROM chunks WHERE document_id=?", (document_id,))
            return cursor.rowcount

    def query_active(self, heads_table, *, document_id: str, principal: str) -> list[dict]:
        """Lee el puntero DynamoDB y devuelve exclusivamente chunks de esa versión y ACL."""
        head = heads_table.get_item(Key={"document_id": document_id}, ConsistentRead=True).get(
            "Item"
        )
        if not head or head.get("tombstone") or not head.get("active_version_id"):
            return []
        if principal not in head.get("allowed_principals", []):
            return []
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT chunk_id, content_sha256, embedding_json FROM chunks "
                "WHERE document_id=? AND version_id=? ORDER BY chunk_id",
                (document_id, head["active_version_id"]),
            ).fetchall()
        return [
            {
                "document_id": document_id,
                "version_id": head["active_version_id"],
                "chunk_id": chunk_id,
                "content_sha256": content_sha,
                "embedding": json.loads(embedding),
            }
            for chunk_id, content_sha, embedding in rows
        ]
