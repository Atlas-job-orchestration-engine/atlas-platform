# AWS lambda-sync worker

| Field | Value |
| --- | --- |
| Job type | `LAMBDA_SYNC` |
| Candidate native operation | Invoke (RequestResponse) |
| Native identity | Qualified function and correlated invocation response |
| Observation | FunctionError, bounded response and approved application evidence |
| Implementation status | Local simulator starter |

A function error differs from a business-rule failure. A lost response is uncertain unless an approved application ledger resolves it. Individual cancellation is unsupported.

Build from the repository root with `mvn -pl :atlas-aws-lambda-sync -am verify`. See the [Compose guide](../../compose/README.md) for local runtime settings, the [route inventory](../../docs/route-inventory.md) for Kafka ownership, and the [team acceptance checklist](../../docs/evidence/README.md) for native proof.
