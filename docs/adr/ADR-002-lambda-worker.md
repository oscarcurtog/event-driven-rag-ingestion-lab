# ADR-002 · Use a bounded Lambda worker

## Decision

Use Lambda with an SQS event source mapping for short, independent tasks. Limit concurrency separately from provider throughput, and use partial batch responses where configured. ECS workers become attractive for long-lived parsing, heavy memory use or persistent provider sessions. Step Functions would help if orchestration requires independently retryable stages and explicit state history.

## Consequences and validation

The queue absorbs spikes, within retention, while timeouts and retry budgets bound worker failures. Watch high-percentile execution duration and oldest backlog age. Revisit the worker model if large-document extraction exceeds a safe execution window or requires workflow checkpoints. [P11 experiment](../experiments/P11_2026-12-05.md)
