# AWS-09 · AWS Batch on EC2

Member 3 owns `aws-batch` and job type `AWS_BATCH_JOB`. The [sandbox record](evidence.md) covers this mode in ap-southeast-2. Production routing remains disabled. Atlas owns admission, new attempts, business decisions and dependency release.

## Build and configure

Run from the repository root with Java 21 and Maven. Offline tests use fake SDK clients. The default build never submits to AWS unless a sandbox test flag was explicitly exported.

```sh
mvn -B -ntp -pl :atlas-aws-batch -am verify
docker build -f connectors/aws/workers/batch/Dockerfile -t atlas-aws-batch:local .
```

The [v1 registry](fixtures/registry.v1.json) is synthetic. Mount a trusted registry outside the checkout. Each target binds the tenant, allowed applications, immutable version, worker, account, region, resource ARN, role and [configuration](schemas/target-config.v1.schema.json). Change the target version whenever any binding changes. [Parameters](schemas/parameters.v1.schema.json) accept only an empty object. The [request](fixtures/request.v1.json) and [observation](fixtures/observation.v1.json) illustrate the envelope. Generate fresh IDs, UTC timestamps and submission deadlines for new authorized attempts.

| Setting | Required value |
| --- | --- |
| SPRING_PROFILES_ACTIVE | native |
| ATLAS_SIMULATOR_ENABLED | false |
| ATLAS_TARGET_REGISTRY_FILE | Read-only file path, or supply ATLAS_TARGET_REGISTRY_JSON instead |
| ATLAS_KAFKA_BOOTSTRAP_SERVERS | Authenticated broker endpoints with TLS and worker-specific ACLs |
| ATLAS_KAFKA_GROUP_ID | Environment prefix followed by atlas-worker-aws-batch-v1 |
| Command and control | atlas.execution.command.aws.batch.v1 |
| Observation | atlas.execution.observed.aws.batch.v1 |
| SPRING_DATASOURCE_URL, SPRING_DATASOURCE_USERNAME, SPRING_DATASOURCE_PASSWORD | Dedicated PostgreSQL database and principal, e.g. atlas_batch, provisioned through external secrets |

Start the packaged worker with `java -jar connectors/aws/workers/batch/target/atlas-aws-batch-0.1.0-SNAPSHOT.jar`. The shared runtime persists the intent, token and resolved snapshot before dispatch, then persists identity and evidence with the observation outbox. Use `tenantId:jobRunId` for partitioning. No worker migration is added. Keep the runtime V1 and V2 migrations and use a distinct database per worker.

## Native execution and controls

The queue ARN is the resource scope. The trusted configuration pins the exact job definition ARN including its positive revision and the only allowed compute environment ARN. DescribeJobQueues and DescribeComputeEnvironments must confirm a valid enabled EC2 binding before SubmitJob. The operator must also protect the queue from concurrent changes. Fargate, Spot, array jobs, dependency lists and caller overrides are outside this claim.

The job name carries a random durable correlation token. Every DescribeJobs response must match the job ID, job ARN, name, queue and revision. No event destination was supplied. Polling is the only observation path.

| AWS status | Evidence or control |
| --- | --- |
| SUBMITTED, PENDING, RUNNABLE | Wait. On authorized stop use CancelJob. |
| STARTING | Wait for real start evidence. On stop use TerminateJob. |
| RUNNING | Report RUNNING. On stop use TerminateJob. |
| SUCCEEDED | Report technical success. |
| FAILED | Report CANCELLED only with the exact worker stop reason. Preserve the raw FAILED status. Otherwise report FAILED. |

The [cancel](https://docs.aws.amazon.com/batch/latest/APIReference/API_CancelJob.html) and [terminate](https://docs.aws.amazon.com/batch/latest/APIReference/API_TerminateJob.html) responses do not establish the final outcome. A queued job can start while cancellation is in flight. Recheck the job and require a fresh authorized control if it is still active. [AWS retries](https://docs.aws.amazon.com/batch/latest/userguide/job_retries.html) stay under one job ID. Evidence includes the native attempt count, configured limit when present, up to ten per-attempt exit codes and available epoch millisecond timestamps. A start time can describe the latest attempt.

**Member 1 handoff** — the shared status enum has no QUEUED state. The ledger also suppresses repeated identical progress states. Queued, retry-waiting and STARTING reads return NO_CHANGE, so Atlas can retain the previous state until a new representable fact arrives. Do not derive queue durations from these observations.

The deployment role needs batch:DescribeJobQueues, batch:DescribeComputeEnvironments and batch:DescribeJobs. SubmitJob is restricted by session policy to the pinned queue, revision and regional account job namespace. CancelJob and TerminateJob use the exact persisted job ARN. The EC2 [instance role](https://docs.aws.amazon.com/batch/latest/userguide/instance_IAM_role.html) is separate. For stalled RUNNABLE jobs check desired capacity, ECS registration, instance role permissions and network access to ECS, image registries and logs.

## IAM and recovery

The production client uses the shared AwsTargetClients STS path. Trust only the assigned worker principal with sts:AssumeRole to the registered role, and configure its external ID reference where required. Keep credentials out of Kafka, snapshots and logs. Allow outbound HTTPS to the regional AWS service and STS. The SDK uses a shared eight-connection pool, a nine-second call bound and one transport attempt. The ledger schedules further reads.

Definite preflight or recognized authorization failures reject submission. A missing or inconsistent receipt, lost response or backend failure after dispatch stays UNKNOWN. Keep the original attempt, token and idempotency key. Reconcile only the scoped identity already persisted. No name or comment search can prove uniqueness. With no ID, hold for Atlas and operator investigation. No automatic resend is supported. A successful control returns NO_CHANGE until a subsequent authoritative observation. The current ledger renders this as CANCEL_NO_CHANGE.

## Sandbox checks and rollback

Use [sandbox.ps1](scripts/sandbox.ps1) from PowerShell in this checkout. Supply the approved account outside source control. The script verifies the default-profile caller through STS in the test and never edits IAM. RUN and LOSS create billable sandbox work.

```powershell
$script = './connectors/aws/workers/batch/scripts/sandbox.ps1'
& $script -Mode RUN -Account $account
& $script -Mode READ_IAM -Account $account -ReadId $completedNativeId
& $script -Mode LOSS -Account $account
```

RUN covers normal execution, a queued stop and a running stop. READ_IAM uses two 15-minute restricted STS sessions for the same existing status read. LOSS injects a lost response after one real submission. A separate observer retains the ID strictly for verifying the outcome. Restrict access to local test logs containing operational IDs. Never blindly repeat an interrupted suite. Check only the IDs from that run, cancel outstanding test work through an authorized control and verify terminal status. No infrastructure is created by the test suite.

Before admission check /actuator/health/readiness, Flyway, broker ACLs, role scope and a canary. Monitor /actuator/metrics, Kafka lag, UNKNOWN age and pending outbox age. On errors stop new admission, drain, preserve the database and group, and roll back to a compatible image digest. Reconcile existing work before resuming. See the [shared runbook](../../docs/runbooks/README.md).
