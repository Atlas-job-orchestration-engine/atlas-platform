# AWS lambda-async worker

| Field | Value |
| --- | --- |
| Job type | `LAMBDA_ASYNC` |
| Candidate native operation | Invoke (Event) |
| Native identity | Qualified function and attempt correlation in the completion channel |
| Observation | Authenticated Lambda destination or approved application ledger |
| Implementation status | Local simulator starter |

HTTP 202 is acceptance. Observe the destination for technical completion and prove correlation through provider retries. Individual cancellation is unsupported.

Build from the repository root with `mvn -pl :atlas-aws-lambda-async -am verify`. See the [Compose guide](../../compose/README.md) for local runtime settings, the [route inventory](../../docs/route-inventory.md) for Kafka ownership, and the [team acceptance checklist](../../docs/evidence/README.md) for native proof.
