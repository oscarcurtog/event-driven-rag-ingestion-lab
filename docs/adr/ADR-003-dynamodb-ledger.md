# ADR-003 · Store job ownership and state in DynamoDB

## Decision

Use conditional updates for lease acquisition and completion. A unique owner token and lease expiration protect against late completion from an old worker. A relational database can provide richer transactional reporting and joins, but would introduce connection and operational requirements. Redis can coordinate short-lived locks but needs a considered durable history design.

## Consequences and validation

Conditional writes protect ledger transitions. External sinks still need idempotent writes and reconciliation. Test contention, lease expiration and a crash between sink write and ledger update. Revisit key distribution and provisioned capacity when workload skew appears. [P6 experiment](../experiments/P6_2026-11-24.md)
