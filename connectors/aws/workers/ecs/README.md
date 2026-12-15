# AWS ecs worker

| Field | Value |
| --- | --- |
| Job type | `ECS_RUN_TASK` |
| Candidate native operation | RunTask |
| Native identity | Registered cluster ARN and task ARN |
| Observation | DescribeTasks, task state events and required container exit codes |
| Implementation status | Designed, fake SDK tests and image build verified. Native and coordinator validation pending. |

## Local verification

Use Java 21, Maven 3.9+ and Docker Desktop for image checks. From the repository root run

```sh
mvn -B -ntp -pl :atlas-aws-ecs -am verify
mvn -B -ntp verify
docker build -f connectors/aws/workers/ecs/Dockerfile -t atlas-aws-ecs:local .
```

JUnit uses an in-memory ECS client and synthetic [fixtures](fixtures). The [Compose stack](../../compose/README.md)
exercises Glue and Batch. Use LF line endings for its Bash scripts. Stop it using
`docker compose -f connectors/aws/compose/compose.yaml down`.

## Registration and scope

The native Spring profile consumes exactly one of `atlas.native.registry-file` and
`atlas.native.registry-json`. See the [registry example](fixtures/registry.v1.json),
[target configuration](schemas/target-config.v1.schema.json) and [parameters](schemas/parameters.v1.schema.json).
Register one Fargate task, a long-ARN cluster, a revision-qualified task definition, private
awsvpc subnets and security groups, one or two pass roles and an ordered list of required containers.
Only empty parameters are supported. Change the target version for any configuration change.
The adapter validates scope and syntax locally. Confirm cluster availability, active revision,
container names, role bindings, image access and private network connectivity during onboarding.
Use jobRunId:attemptId up to 255 characters for the ECS group. The long task ARN must fit 256 characters.

Use the shared runtime's dedicated PostgreSQL datasource, Kafka credentials, `ATLAS_KAFKA_BOOTSTRAP_SERVERS`
and `ATLAS_KAFKA_GROUP_ID=atlas-worker-aws-ecs-v1`. The command and control topic is
`atlas.execution.command.aws.ecs.v1` and observations use `atlas.execution.observed.aws.ecs.v1`.
The ledger owns deduplication, the durable UUID, authorization of CANCEL/RECONCILE, fencing and publication.
Coordinator native admission is disabled in the current catalog. Member 1 owns enablement after review.

## Identity, recovery and evidence

The worker hashes the durable UUID into a 64-character client token and sets startedBy to the UUID.
Only a fresh PENDING dispatch within 30 minutes and before the submission deadline can submit.
Keep the cluster, region, token and complete request identical for duplicate delivery. ECS token
validity ends at the earlier of 24 hours or task lifetime plus one hour.
The SDK makes one attempt. Recovery never calls RunTask. See [AWS idempotency](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/ECS_Idempotency.html).

| Evidence | Adapter decision |
| --- | --- |
| One scoped task and no failures | SUBMITTED with account, region, cluster and task ARN |
| Failure entries alone, invalid parameter, missing cluster, denied credentials or throttling | Reject submission with a bounded category |
| Mixed results, missing identity, conflict, unknown service error or lost response | UNCERTAIN. Reconcile the original attempt |
| Provisioning, pending, activation or stopping | Preserve prior status. The shared status enum lacks QUEUED |
| RUNNING | Report technical progress |
| STOPPED with EssentialContainerExited | Require exactly one zero exit per required name for success. A nonzero required exit fails |
| STOPPED with UserInitiated | CANCELLED. StopTask acknowledgment alone yields no state change |
| Start failure, interruption, termination or scheduler stop | FAILED |
| Missing proof, unbound identity or unavailable read/control | Return unavailable and use the ledger's staleness and control handling |

Exit facts use zero-based indexes into requiredContainers. Raw stop reasons and SDK messages are excluded.
When identity is missing, ListTasks by startedBy must yield one unpaginated match. Verify cluster, ARN,
definition, group and startedBy through DescribeTasks before accepting it. Fast stopped tasks may
disappear from that listing. Keep UNKNOWN and escalate with the attempt ID if evidence remains unavailable.
For cancellation, require a bound identity and recheck it before StopTask. Poll for the actual outcome.

Optionally bind one dedicated standard SQS queue per immutable target. Restrict queue writes to the
approved EventBridge rule and account. Filter ECS Task State Change to RUNNING and STOPPED for this
cluster and revision. Preserve the original envelope, group, startedBy and container fields.
The shared poller and ledger authenticate the source and check attempt binding. Polling covers missing
or incomplete events. Confirm the event shape against the approved workload before enabling it.

### Returning ECS status through EventBridge, SNS and SQS

Deploy [events.yaml](examples/fargate/events.yaml) in the target account and region. Use a unique
stack name of at most 64 characters for the rule. From the repository root, set the profile, region,
stack name and ARNs to the approved target before running the following PowerShell command.

```powershell
aws cloudformation deploy --profile $profile --region $region --stack-name $stackName `
  --template-file connectors/aws/workers/ecs/examples/fargate/events.yaml `
  --capabilities CAPABILITY_IAM `
  --parameter-overrides "ClusterArn=$clusterArn" "TaskDefinitionArn=$revisionArn"
aws cloudformation describe-stacks --profile $profile --region $region --stack-name $stackName `
  --query 'Stacks[0].Outputs'
```

1. Register the EventQueueArn output as configuration.eventQueueArn on a new immutable target version.
   Grant the existing worker target role sqs:ReceiveMessage and sqs:DeleteMessage on that queue.
   The stack creates only the publishing role. Keep the task execution role separate.
2. Start the native worker with that registry, its Kafka group and its own database. The standalone
   Demo.java runner only polls. A worker command must have a ledger entry with matching tenant,
   target version, jobRunId:attemptId group and startedBy correlation token.
3. The rule routes only the registered revision's RUNNING and STOPPED events. SNS raw delivery
   preserves the EventBridge envelope. The worker validates it before the runtime stages the event
   and acknowledges delivery. Its outbox publishes to atlas.execution.observed.aws.ecs.v1.
4. Inspect the Kafka key, nativeIdentity, observationSequence, executionStatus and evidence.source.
   ECS_EVENT identifies pushed evidence. ECS_DESCRIBE_TASKS identifies a polling result. Either may
   arrive first. The ledger suppresses redundant progress and guards terminal state. Inspect
   native_event_inbox and native_event_quarantine if an expected event is missing.
5. Coordinator intake requires an approved native route and a pinned attempt. Only the coordinator
   evaluates business success. For teardown drain active attempts and the queue before deleting
   the stack. Queue deletion discards any messages still pending.

## IAM and operations

Allow the worker identity to assume only the registered role. Restrict trust to that principal and
resolve externalIdRef through the shared provider when required. The role and generated session policy
need RunTask on the exact revision conditioned on ecs:cluster, DescribeTasks and StopTask on the
cluster's task ARN prefix, ListTasks on * conditioned on ecs:cluster, and iam:PassRole only on
registered execution/task roles for ecs-tasks.amazonaws.com. Optional polling needs sqs:ReceiveMessage
and sqs:DeleteMessage on the exact queue. Verify these bindings against the
[ECS authorization table](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonelasticcontainerservice.html).

Before approved sandbox validation, record target version, route, IAM allow/deny checks and expected exits.
Run success, nonzero exit, cancellation race, delayed event and lost-response cases. Compare each receipt
and observation with the scoped task. Retain redacted IDs, timestamps and exit indexes. For stalled tasks
check readiness, role access, polling and outbox lag before requesting reconciliation. Drain the worker,
confirm test tasks stopped, release only test-owned event resources under the approved cleanup plan and
record residual resources. Keep the ledger for replay investigation.

See the [route inventory](../../docs/route-inventory.md) and [team evidence checklist](../../docs/evidence/README.md).
