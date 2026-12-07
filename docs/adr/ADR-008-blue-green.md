# ADR-008 · Switch index and model after catch-up

## Decision

Use separate generations, rebuild Green from an explicit revision snapshot, then replay deltas. Validate the candidate through a watermark and switch generation and query model atomically. Keep Blue current during evaluation where rollback policy allows. In-place rebuild has lower storage overlap but risks mixed embeddings. Full dual writes speed catch-up but need a durable recovery path for partial writes.

## Consequences and validation

Budget for backfill, delta replay and temporary overlap. Verify access, delete propagation, checksums and candidate retrieval quality before moving traffic. P14 demonstrated a small scripted journal, generation switch and rollback. Distributed journal failure, live shadow and canary were not exercised. [P14 experiment](../experiments/P14_2026-12-06.md)
