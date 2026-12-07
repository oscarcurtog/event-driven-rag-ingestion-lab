# Operations and observability

Responses here apply to the LocalStack lab. AWS dashboards, paging, retention tooling and automatic recovery remain staging design.

## Signals and starting thresholds

| Signal | Starting criterion | Operator decision |
|---|---|---|
| Queue visible/in-flight and arrival/drain rate | Visible increases across three samples and ingress outpaces completions | Inspect mapping state, concurrency and quota before scaling. |
| Oldest-message age or indexing age | Above agreed freshness SLO for three periods | Correlate backlog, source revisions and completion times. |
| DLQ delta | More than zero new messages in a review interval | Preserve failures and classify root cause. |
| Lambda errors, throttles and duration | Sustained increase or duration near timeout | Correlate by phase and per-record outcome. |
| Provider 429, 503 or breaker OPEN | Repeated 429 or breaker OPEN | Determine whether to reduce demand or pause. |
| Source vs ledger vs receipts | Missing latest revisions or completed jobs without receipts in two windows | Confirm eventual processing and investigate before replaying. |
| Green catch-up progress | Watermark stops moving or diverges from source manifest | Hold cutover and reconcile. |

These thresholds are proposed. Use `scripts.reconcile` for current lab evidence, structured worker logs for attempts and SQS for approximate counts. Reconciliation reads separate services, so concurrent writes can produce transient differences. SQS age and AWS CloudWatch metric parity were not established in LocalStack. A zero Lambda error count can coexist with per-record batch failures. [Detailed lab alerts](runbooks/RB-02-observability-alerts.md)

## Incident actions

| Scenario | Actions and exit check |
|---|---|
| RB-01. Backlog increases | Check mapping, visible/in-flight counts, worker errors and provider demand. Compare arrival and completion rates. Resume or adjust concurrency within quota and verify age falls. [Reconciliation](runbooks/RB-01-reconciliation.md) |
| RB-02. DLQ grows | Read structured failures and classify poison inputs versus dependency outages. Confirm the fix and object revision, use dry-run and replay a bounded sample. Check new failures and correct receipts before continuing. |
| RB-03. Embeddings unavailable | Confirm breadth, pause mapping, preserve queued messages, wait for a healthy probe and resume with low concurrency. Monitor DLQ delta, age and completed jobs. [Outage procedure](runbooks/RB-03-embeddings-outage.md) |
| RB-04. Stuck processing | Correlate processing ID and attempt. Check lease expiry and current owner. Allow guarded reacquisition after expiry and verify a valid receipt and completion. |
| RB-05. Partially indexed revision | Keep last authorized publication, compare expected/persisted chunks and checksums, and replay missing writes with idempotent keys before switching. |
| RB-06. Deleted document remains visible | Contain exposure. Verify source delete marker/tombstone, active generation, ACL and caches. Reconcile outstanding revisions before restoring normal access. |
| RB-07. Green falls behind Blue | Hold switch, verify snapshot and per-document event order, replay deltas, recheck watermark/ACL/checksums and record rollback eligibility. |

```bash
.venv/bin/python -m scripts.reconcile
.venv/bin/python -m scripts.replay_dlq --dry-run --max-messages 3
.venv/bin/python -m scripts.pause_consumer
.venv/bin/python -m scripts.resume_consumer --maximum-concurrency 2
```

Pause and resume target the principal lab mapping. Wait for in-flight work to settle. Replay inspection changes visibility transiently and restores it. Confirmed replay is a separate operator action and should follow a demonstrated fix.
