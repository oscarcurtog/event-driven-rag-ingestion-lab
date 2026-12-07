# ADR-004 · Identify work by document, revision and pipeline

## Decision

Use document identity, source revision and pipeline version for the job key. Prefer S3 VersionId when available, keep ETag as a fallback indicator for unversioned inputs and compute content SHA-256 independently. Message IDs describe delivery attempts. Source keys alone collapse replacements, and content hashes alone ignore intentional reprocessing and metadata changes.

## Consequences and validation

Track each document's latest accepted sequencer independently. Test two distinct message IDs for one revision, a different revision on the same key and new pipeline processing over unchanged source. Production authorization, tombstones and receipts still need reconciliation across stores. [P9 experiment](../experiments/P9_2026-12-01.md)
