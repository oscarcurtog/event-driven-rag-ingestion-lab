# ADR-001 · Buffer S3 notifications with SQS Standard

## Decision

Use SQS Standard between S3 and the Lambda worker. The queue retains work across downstream slowdowns and supports bounded redrive. FIFO would require a compatible routing path and group design. Per-document source revisions address the ordering this workflow needs. Direct S3-to-Lambda reduces components at the cost of independent backlog and replay controls. EventBridge is a candidate when event routing needs more destinations or an archive.

## Consequences and validation

The worker must tolerate duplicates and delayed revisions. Validate load, redrive, late deletes and reconciliation after missed notifications. Revisit FIFO or a journal if future workflows require stronger ordering than per-object transitions. [P3 experiment](../experiments/P3_2026-11-20.md)
