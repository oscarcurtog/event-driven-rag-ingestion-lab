# Production readiness review

The repository exercises ingestion with synthetic data in LocalStack. This review records the existing controls and the gates an AWS staging deployment would need to pass.

## Security boundary

| Surface | Lab control | Staging gate |
|---|---|---|
| Credentials and network | Allowlisted LocalStack endpoint, explicit dummy SDK credentials, disabled environment proxies and a mock STS account check in entry points | Use temporary role credentials, an independent account and real IAM controls. Keep the emulator client isolated from production code. |
| Event origin | Queue policy grants S3 send access with source bucket and account conditions. Worker checks bucket and key prefix/suffix. | Deny unapproved queue producers. Validate notifications and account boundaries, including malformed events. A plausible S3 body does not authenticate a sender. |
| Runtime permissions | Lab role scopes common actions to lab resources but is shared across demos | Use one runtime role per workload. Scope queue actions, object-revision reads, DynamoDB updates, log writes and applicable KMS permissions to approved resources. Separate deployment and replay operators from worker permissions. |
| Secrets and data | Synthetic fixtures and deterministic provider. Ignore private source files and environment overrides. | Store necessary secrets in managed secrets storage, limit their readers, rotate and audit access. Put object and queue encryption, retention and deletion controls under policy. |
| Worker telemetry | Structured statuses and hashed document keys, with source descriptors persisted in controlled state | Audit exception output and every log producer. Restrict log/ledger access and keep payloads, identifiers with PII, tokens and document text out of telemetry. Hashing predictable keys alone is weak protection. |
| Tenant authorization | Publication and ACL behavior are exercised in isolated demos | Authorize retrieval against current policy, including after updates, revocation and rollback. Validate tenant isolation, cached results and deletion propagation across generations. |
| Untrusted documents | Synthetic header checks and mock embeddings | Validate file sizes and formats, isolate extraction and treat all extracted text as untrusted. FT-124 prompt injection is a staging design case. The lab has no live LLM or tool-using query path to exercise it. |

References for [S3 destination policies](https://docs.aws.amazon.com/AmazonS3/latest/userguide/grant-destinations-permissions-to-s3.html) and [Lambda/SQS permissions](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-configure.html).

## Ten prioritized risks

Likelihood and impact describe a plausible first production deployment. They are review estimates.

| Priority | Risk | Likelihood | Impact | Mitigation or gate |
|---:|---|---|---|---|
| 1 | Unintended disclosure across tenants, logs or index generations | Medium | Critical | Enforce current ACL and tenant policy, restrict logs and run negative cross-tenant tests. |
| 2 | Unauthorized producer or overprivileged replay operator | Medium | Critical | Restrict queue senders and roles, verify origin, audit replay and challenge denied paths. |
| 3 | Quiet ingestion gap when the queue drains | Medium | High | Reconcile source, ledger and index receipts or committed generations. Alert on age and missing revisions. |
| 4 | Stale event publishes a prior revision or revives a delete | High | High | Order per document, hold tombstones and conditionally advance publication. Reconcile from authoritative revisions. |
| 5 | Crash between external index write and ledger completion | Medium | High | Use deterministic sink keys, fence writes where supported, reconcile orphan or missing writes and retry safely. |
| 6 | Provider outage or quota throttle exhausts retries | High | High | Shared limiter, circuit breaker, pause consumer and recover through a probe and controlled drain. |
| 7 | Poison or oversized input monopolizes worker time | Medium | High | Validate input early, isolate by message, cap size/time and send exhausted failures to DLQ. |
| 8 | Blue-Green cutover exposes stale content or mixed models | Medium | High | Replay deltas through a watermark, verify ACL/data, switch index and query model atomically and retain a valid fallback. |
| 9 | Traffic or backfill exceeds budget and freshness target | High | High | Size against quotas and processing age, cap batch demand and review spend by stage. |
| 10 | Region loss or LocalStack/AWS behavior mismatch | Medium | High | Qualify real-service behavior in isolated staging and rehearse restore/failover against approved RPO/RTO. |

## Capacity and cost

Size the slowest stage first. With an embedding budget of 100 requests per minute and five requests per document, the theoretical ceiling is 20 documents/minute before retries, token limits or competing workloads. If workers can complete 12 documents/minute, the effective ceiling is 12. A push of 1,000 documents then takes at least about 84 minutes to drain with no new arrivals. If 8 more documents/minute arrive, net drain is 4/minute and backlog recovery is approximately 250 minutes. These figures are sizing examples. The configured mock clock accelerates local runs.

For a real estimate, record documents and chunks per day, mean and tail tokens per chunk, provider batch size, retry amplification, queue retries, worker memory-duration, DynamoDB operations and stored vector size. Model provider cost as billable tokens or requests times the selected SKU rate. Add queue requests, Lambda compute, database reads/writes, index storage, logs and transfers separately. Use the actual region, provider and volume tier when pricing staging.

A Blue-Green backfill recomputes vectors for the candidate corpus and retains both generations through rollback. Budget for catch-up work, two copies of vector/index storage during overlap, and additional query work for any sampled shadow traffic. Split candidate batch work from the live query budget and stop migration if catch-up falls behind.

## Account and region

This lab runs in one mock account and region. An AWS staging design would isolate operator and runtime roles, encryption and spend in a dedicated account. For multi-region recovery, choose a writer policy, replicate authoritative objects and tombstones, checkpoint each consumer and reconstruct the index deterministically. Treat replication lag and concurrent writes as independent concerns. Test region loss against recovery point and recovery time targets, including restore, redirect and rollback.

## AWS staging checklist

Design only. This repository configures local resources.

- Confirm sandbox account, region, access approvals, teardown ownership and a budget stop. Use the staging IaC and isolated roles.
- Verify S3 notification scope, queue/KMS policies, least privilege and negative IAM paths. Confirm logs contain no real personal data or credentials.
- Configure Lambda timeout before setting visibility and batch behavior. Include batching time in visibility and choose redrive from evidence. [AWS event source mapping settings](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-configure.html)
- Inject duplicates, late updates/deletes and a failure after durable index write. Verify safe replay, partial batch behavior, fencing and reconciliation.
- Exercise 429 and outage with a small synthetic workload. Confirm pause ownership, queue retention, probe success, recovery time and alert delivery.
- Benchmark realistic synthetic sizes and concurrency. Measure p95 indexing age, query latency, throughput, provider quotas and per-stage spend.
- Exercise index migration with live-equivalent synthetic deltas. Validate watermark, manifest, ACL, model pairing, rollback and old-generation retirement.
- Document tested paths, SKIPs and known gaps. Remove resources only after collecting evidence.
