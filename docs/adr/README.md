# Architecture decisions

| ADR | Decision |
|---|---|
| [001](ADR-001-standard-queue.md) | Buffer S3 events with SQS Standard |
| [002](ADR-002-lambda-worker.md) | Use a bounded Lambda ingestion worker |
| [003](ADR-003-dynamodb-ledger.md) | Use conditional writes for ownership and job state |
| [004](ADR-004-version-aware-idempotency.md) | Identify work by source revision and pipeline version |
| [005](ADR-005-shared-embedding-rate-limiter.md) | Enforce a shared provider rate limit |
| [006](ADR-006-circuit-breaker-and-pause.md) | Pause polling during provider outages |
| [007](ADR-007-versioned-publishing-and-mock-index.md) | Publish only validated revisions |
| [008](ADR-008-blue-green.md) | Backfill, catch up and switch model with index |
| [009](ADR-009-observability-and-reconciliation.md) | Reconcile source, ledger and index receipts |
| [010](ADR-010-localstack.md) | Use LocalStack and a deterministic embedding provider |
