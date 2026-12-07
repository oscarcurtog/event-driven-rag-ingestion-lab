# Event-Driven RAG Ingestion Lab

A Python and LocalStack lab for the reliability work behind retrieval-augmented generation. It follows synthetic documents from S3 notifications through SQS and Lambda to a DynamoDB processing ledger. The experiments focus on duplicates, failed deliveries, provider outages, and safe index changes.

**Start here:** [Run the lab](#run-the-lab) · [Experimental evidence](#experimental-evidence) · [Operations](docs/runbooks.md) · [Architecture review](docs/production-readiness.md)

## Architecture

```mermaid
flowchart LR
    S3["S3 · synthetic inputs"] -->|"ObjectCreated"| Q["SQS Standard"]
    Q -->|"Event source mapping"| W["Lambda · ingestion worker"]
    Q -->|"Redrive after retries"| DLQ["SQS dead-letter queue"]
    W -->|"Read object revision"| S3
    W --> D["DynamoDB · job lease, revision and receipt"]
    W --> M["Deterministic embedding mock"]
    R["Reconciliation report"] -.-> S3
    R -.-> D
    R -.-> Q
    R -.-> DLQ
```

The worker identifies each job by document, source revision and pipeline version. Conditional writes reserve the job and fence stale owners. A receipt records completion of the embedding stage. It does not contain vectors. Separate P10 and P14 demos use SQLite for mock index generations and DynamoDB for publication and routing decisions.

## Run the lab

Use Python 3.12, a running Docker engine and a LocalStack installation with S3, SQS, Lambda, IAM and DynamoDB available on port 4566. The recorded integration runs used LocalStack Pro. Configure your own LocalStack access outside this repository. [LocalStack setup](https://docs.localstack.cloud/aws/getting-started/)

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m scripts.preflight
.venv/bin/python -m scripts.bootstrap
.venv/bin/python -m scripts.configure_s3_events
.venv/bin/python -m scripts.deploy_lambda
.venv/bin/python -m scripts.lambda_demo
```

Preflight checks the repository environment and LocalStack account. SDK clients allow only the configured LocalStack host and port and supply explicit dummy credentials. [Security and staging](docs/production-readiness.md#security-boundary)

```bash
.venv/bin/ruff check .
.venv/bin/ruff format --check .
.venv/bin/python -m pytest -m 'not integration' -q
.venv/bin/python -m pytest -m integration -q
```

Integration tests report **SKIP** if LocalStack is unavailable. The [Spanish lab guide](docs/lab-guide-es.md) explains the failure demos and the opt-in load test.

## Experimental evidence

| Scenario | Recorded outcome | Scope |
|---|---|---|
| Embedding outage and recovery | Paused polling during a five-minute mock outage. The dedicated queue retained 1,000 messages and drained after a recovery probe. [P8 continuation](docs/experiments/p8-scale-2026-12-01.md) | LocalStack and a deterministic provider |
| Batch with a failed record | Partial batch responses reported the failed SQS record to support selective retry. [P11](docs/experiments/P11_2026-12-05.md) | Small synthetic batch |
| Ingestion reconciliation | Compared source inventory, ledger and receipts to surface incomplete ingestion even when queues appear healthy. [P12](docs/experiments/P12_2026-12-05.md) | Receipt-based local check |
| Load baseline | 1,000 completed jobs and mock receipts, 5,000 mock embedding requests, no DLQ messages observed. [P13 baseline](docs/experiments/LOAD_1000_20261205T212556Z_20261205T212556Z-b8cdbf.md) | P13 remains partial. Baseline only |
| Blue-Green migration | Three initial documents, four controlled changes, generation and model switched together, then rollback. [P14](docs/experiments/P14_2026-12-06.md) | P14 remains partial. Simulated change journal and offline comparison |

All results describe local experiments with synthetic data. Production IAM enforcement, throughput, provider cost, retrieval quality, live shadow traffic and canary routing need separate validation.

## Review the design

| Start with | What it covers |
|---|---|
| [Architecture decisions](docs/adr/README.md) | Queue choice, workers, ledger, throttling, index migrations and emulation |
| [Operations and observability](docs/runbooks.md) | Alerts, reconciliation, outage recovery, replay and rollback |
| [Production readiness](docs/production-readiness.md) | Security, ten risks, capacity and cost, regional failure and staging gates |
| [Five-minute walkthrough](docs/interview.md) | Trade-offs, measured results and evidence boundaries |
| [Lab roadmap](PLAN.md) | Phase status and detailed experiment records |
