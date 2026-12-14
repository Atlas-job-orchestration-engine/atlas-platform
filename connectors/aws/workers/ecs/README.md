# AWS ecs worker

| Field | Value |
| --- | --- |
| Job type | `ECS_RUN_TASK` |
| Candidate native operation | RunTask |
| Native identity | Registered cluster ARN and task ARN |
| Observation | DescribeTasks, task state events and required container exit codes |
| Implementation status | Local simulator starter |

Verify client token scope and replay window with identical parameters. Check failures alongside returned tasks and verify StopTask through observed state.

Build from the repository root with `mvn -pl :atlas-aws-ecs -am verify`. See the [Compose guide](../../compose/README.md) for local runtime settings, the [route inventory](../../docs/route-inventory.md) for Kafka ownership, and the [team acceptance checklist](../../docs/evidence/README.md) for native proof.
