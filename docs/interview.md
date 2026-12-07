# Five-minute architecture walkthrough

## 0:00–0:45 · Problem

A RAG index is useful only if it reflects the right source revisions. Ingestion should survive duplicate delivery, retry safely and show when it failed to keep up. I used synthetic documents and LocalStack to exercise failure recovery before adding an external embedding service.

## 0:45–1:45 · Design

S3 events reach a Standard SQS queue. A Lambda event source mapping pulls work and redrives exhausted messages to a DLQ. A DynamoDB job ID combines the document, source revision and pipeline version. Conditional writes reserve the job, and an owner token prevents stale attempts from finalizing a newer owner's work. Partial batch responses let SQS retry a failed item without redoing the other records. A shared limiter controls mock provider demand separately from Lambda concurrency.

## 1:45–2:45 · Failure handling

During an outage, stopping calls to the dependency and stopping message polling are separate controls. The breaker handles the first. The operator pauses the event source mapping for the second, checks a recovery probe and then resumes gradual drain. I look at source inventory, ledger and receipts because an empty queue cannot establish ingestion completeness.

## 2:45–3:45 · Index changes

Build Green from an explicit revision snapshot while Blue serves. Record and replay changes, including deletes, during backfill. Compare the candidate against the current source, then switch the active index and matching query embedding model in one conditional operation. A rollback is safe only while Blue reflects the allowed revisions.

## 3:45–5:00 · Evidence and trade-offs

In a local load baseline, 1,000 synthetic documents produced 1,000 completed jobs and mock receipts with no observed DLQ messages. The test did not cover mixed fault load or production capacity. The migration demo used three starting documents and four controlled changes. It exercised the conditional switch and rollback with a simulated change journal; it did not send real query traffic to a canary.

I chose SQS Standard because reordering is handled by document revisions and the worker is idempotent. I chose Lambda for bounded work and DynamoDB conditional updates for the ledger. A production rollout would need IAM negative tests, real-service quotas and timings, revision reconciliation against a durable vector store, and a tenant-isolation review.
