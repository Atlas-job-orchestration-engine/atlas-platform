# AWS glue worker

| Field | Value |
| --- | --- |
| Job type | `GLUE_ETL_JOB` |
| Candidate native operation | StartJobRun |
| Native identity | Job name and JobRunId in the registered account and region |
| Observation | GetJobRun and optional state events |
| Implementation status | Local simulator starter |

Use BatchStopJobRun for authorized controls. StartJobRun has no generic submission token. Prove any recovery marker before using it.

Build from the repository root with `mvn -pl :atlas-aws-glue -am verify`. See the [Compose guide](../../compose/README.md) for local runtime settings, the [route inventory](../../docs/route-inventory.md) for Kafka ownership, and the [team acceptance checklist](../../docs/evidence/README.md) for native proof.
