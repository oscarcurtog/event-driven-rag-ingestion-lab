from ingestion_lab.observability import dashboard_state
from ingestion_lab.reconciliation import reconcile


def test_empty_queue_and_zero_errors_do_not_hide_dlq_and_missing_index():
    result = dashboard_state(
        visible=0,
        in_flight=0,
        oldest_age_seconds=180,
        dlq_visible=200,
        completed=800,
        indexed=800,
    )
    assert result["status"] == "INCOMPLETE"
    assert "DLQ_NOT_EMPTY" in result["reasons"]


def test_reconciliation_finds_source_without_ledger_and_completed_without_index():
    source = [
        {"bucket": "fundamento-lab-test", "key": "incoming/a.pdf"},
        {"bucket": "fundamento-lab-test", "key": "incoming/b.pdf"},
    ]
    ledger = [
        {
            "bucket": "fundamento-lab-test",
            "key": "incoming/a.pdf",
            "processing_id": "p-a",
            "status": "COMPLETED",
        },
    ]
    result = reconcile(source, ledger, [])
    assert result["status"] == "INCOMPLETE"
    assert result["completed_without_index"] == ["incoming/a.pdf"]
    assert result["missing_ledger"] == ["incoming/b.pdf"]


def test_reconciliation_reports_retryable_and_orphan_index_receipt():
    source = [{"bucket": "fundamento-lab-test", "key": "incoming/a.pdf"}]
    ledger = [
        {
            "bucket": "fundamento-lab-test",
            "key": "incoming/a.pdf",
            "processing_id": "p-a",
            "status": "RETRYABLE",
        }
    ]
    index = [{"processing_id": "orphan"}]
    result = reconcile(source, ledger, index)
    assert result["not_completed"] == [{"key": "incoming/a.pdf", "status": "RETRYABLE"}]
    assert result["orphan_index_receipts"] == ["orphan"]


def test_reconciliation_detects_source_update_not_seen_by_ledger():
    source = [{"bucket": "fundamento-lab-test", "key": "incoming/a.pdf", "etag": "new"}]
    ledger = [
        {
            "bucket": "fundamento-lab-test",
            "key": "incoming/a.pdf",
            "processing_id": "p-a",
            "status": "COMPLETED",
            "source_revision": "etag:old",
        }
    ]
    result = reconcile(source, ledger, [{"processing_id": "p-a"}])
    assert result["source_revision_mismatch"] == ["incoming/a.pdf"]
    assert result["status"] == "INCOMPLETE"


def test_dashboard_alerts_on_lag_and_backlog():
    result = dashboard_state(
        visible=3,
        in_flight=2,
        oldest_age_seconds=180,
        dlq_visible=0,
        completed=5,
        indexed=5,
        indexing_lag_seconds=180,
    )
    assert result["status"] == "INCOMPLETE"
    assert "QUEUE_BACKLOG" in result["reasons"]
    assert "INDEXING_LAG_OVER_SLO" in result["reasons"]
    assert "QUEUE_OLDEST_AGE_OVER_SLO" in result["reasons"]


def test_dashboard_detects_completed_without_index_receipt():
    result = dashboard_state(
        visible=0,
        in_flight=0,
        oldest_age_seconds=0,
        dlq_visible=0,
        completed=10,
        indexed=9,
    )
    assert result["status"] == "INCOMPLETE"
    assert "LEDGER_INDEX_MISMATCH" in result["reasons"]
