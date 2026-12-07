# P15 · Public release preparation

## Change under review

The English README points to the architecture, historical experiments, operating procedures, security and staging review, and interview walkthrough. The existing Spanish lab instructions remain available. Historical output has workstation paths and private checkout names redacted.

Preflight now runs without the author's adjacent checkout. It retains the repository venv, Docker, endpoint/health and emulated STS checks. The worker's stale-event log uses a hashed key and input-validation errors avoid echoing the bucket or key. Demo log lookups correlate by key hash. The quickstart uploads a unique synthetic object on each run and waits for a successful worker result with the matching hash.

## Verification

| Check | Result |
|---|---|
| Ruff lint and format | Passed |
| Suite before allowing access to LocalStack | 69 passed, 14 skipped because the endpoint was inaccessible |
| Same suite with LocalStack access | 83 passed |
| Preflight and quickstart with an existing LocalStack Pro 2026.10.8 instance | Passed. Verified bootstrap, S3 notifications, mapping deployment and one successful synthetic document with `index_receipt_created=true`, then zero visible and in-flight source messages |
| AWS staging, FT-124, advanced P13 and P14 cases | Outside this verification. Documented as staging design or pending experiments |

LocalStack had existing lab resources. The smoke verifies the documented runtime commands against that instance and does not represent a clean installation on a new host. Timing and cumulative provider counters from the shared environment are not used as load evidence.
