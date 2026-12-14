# AWS ec2-ssm worker

| Field | Value |
| --- | --- |
| Job type | `EC2_SSM_COMMAND` |
| Candidate native operation | SendCommand |
| Native identity | Command ID and registered managed-node invocation |
| Observation | GetCommandInvocation and scoped command events |
| Implementation status | Local simulator starter |

Start with one managed node and an approved versioned SSM document. Confirm plugin exit status and eventual visibility before evaluating completion.

Build from the repository root with `mvn -pl :atlas-aws-ec2-ssm -am verify`. See the [Compose guide](../../compose/README.md) for local runtime settings, the [route inventory](../../docs/route-inventory.md) for Kafka ownership, and the [team acceptance checklist](../../docs/evidence/README.md) for native proof.
