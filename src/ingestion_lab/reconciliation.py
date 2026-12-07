"""Reconciliación documental de solo lectura entre inventario, ledger e índice mock."""


def reconcile(source_objects: list[dict], ledger_rows: list[dict], index_rows: list[dict]) -> dict:
    """Compara la última fila de ledger por key con recibos de indexación."""
    ledger_by_key = {}
    for row in ledger_rows:
        ledger_by_key.setdefault((row.get("bucket"), row.get("key")), []).append(row)
    indexed_ids = {row["processing_id"] for row in index_rows}
    missing_ledger, not_completed, completed_without_index, source_revision_mismatch = (
        [],
        [],
        [],
        [],
    )
    reconciled = 0
    for source in source_objects:
        identity = (source["bucket"], source["key"])
        rows = ledger_by_key.get(identity, [])
        if not rows:
            missing_ledger.append(source["key"])
            continue
        latest = max(rows, key=lambda row: row.get("updated_at", ""))
        etag = source.get("etag")
        expected_revision = "etag:" + etag.strip('"') if etag else None
        if expected_revision and latest.get("source_revision") != expected_revision:
            source_revision_mismatch.append(source["key"])
            continue
        if latest.get("status") != "COMPLETED":
            not_completed.append({"key": source["key"], "status": latest.get("status")})
        elif latest.get("processing_id") not in indexed_ids:
            completed_without_index.append(source["key"])
        else:
            reconciled += 1
    orphan_receipts = sorted(
        row["processing_id"]
        for row in index_rows
        if not any(row["processing_id"] == ledger.get("processing_id") for ledger in ledger_rows)
    )
    incomplete = bool(
        missing_ledger
        or not_completed
        or completed_without_index
        or source_revision_mismatch
        or orphan_receipts
    )
    return {
        "status": "INCOMPLETE" if incomplete else "RECONCILED",
        "source_objects": len(source_objects),
        "reconciled_objects": reconciled,
        "missing_ledger": sorted(missing_ledger),
        "not_completed": not_completed,
        "completed_without_index": sorted(completed_without_index),
        "source_revision_mismatch": sorted(source_revision_mismatch),
        "orphan_index_receipts": orphan_receipts,
    }
