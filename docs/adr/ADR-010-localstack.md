# ADR-010 · Use LocalStack and deterministic embeddings

## Decision

Run the lab against LocalStack with dummy credentials and constrain traffic to the configured endpoint. Use a deterministic provider to control latency, quota exhaustion and failure injection. AWS development plus a real provider such as Bedrock would establish IAM behavior, changing service quotas, billing and retrieval quality at the cost of access, spending and repeatability.

## Consequences and validation

The lab validates code paths and selected integration behavior. Record version-specific differences and report skipped integrations. Move to a separately approved staging environment for real-service performance, privacy, security and cost testing. [Emulator comparison](../localstack-vs-aws.md) · [Staging design](../production-readiness.md#aws-staging-checklist)
