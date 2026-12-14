# AWS batch worker

| Field | Value |
| --- | --- |
| Job type | `AWS_BATCH_JOB` |
| Candidate native operation | SubmitJob |
| Native identity | Batch job ID in the registered account and region |
| Observation | DescribeJobs and job state events |
| Implementation status | Local simulator starter |

CancelJob for queued jobs or TerminateJob for active jobs. Document native retry settings. A lost response requires recovery by a proven marker.

Build from the repository root with `mvn -pl :atlas-aws-batch -am verify`. See the [Compose guide](../../compose/README.md) for local runtime settings, the [route inventory](../../docs/route-inventory.md) for Kafka ownership, and the [team acceptance checklist](../../docs/evidence/README.md) for native proof.
