# AWS-09 and AWS-14 · Batch sandbox record

Member 3 · 2026-12-15 · ap-southeast-2 · worker 0.1.0-SNAPSHOT · AWS route v1 · target v1 · shared checkout 6cc53f5. The operator's default CLI profile was checked through STS against the approved member account and user. This page includes only identifier prefixes. [Run instructions](README.md).

## Live notifications on 2026-12-15

The [Kafka round trip](../../integration-tests/member-3.md#live-eventbridge-verification) passed on the integration checkout. The native worker assumed AtlasBatchWorkerRole and submitted one EC2 job (`c40987ec`) using revision 1. Kafka received SUBMITTING, SUBMITTED, RUNNING and SUCCEEDED. EventBridge notifications `2a87f627` and `a37bcfe0` supplied the last two observations via the encrypted queue. AWS reported one attempt, exit 0 and 120194 ms between start and stop. The test matched the terminal event ID to the processed PostgreSQL inbox entry for the configured queue and verified that the stored scoped identity matched the submission receipt and terminal Kafka observation.

The earlier direct tests below document the original baseline. This notification run covered successful completion only. Cancellation, termination and retry delivery through EventBridge still need separate live tests.

## Earlier native checks

DescribeJobQueues returned exactly one enabled and valid environment. DescribeComputeEnvironments reported EC2. The enabled queue used the approved active EC2 job definition revision 1, one attempt, 1 vCPU, 512 MiB and a 600 second timeout. No event destination was configured. The adapter used SubmitJob and DescribeJobs. Each control was preceded by an identity check.

| Case | Attempt / job prefixes | Observed evidence | Result |
| --- | --- | --- | --- |
| Completion | 9c0fa366 / 7f5b967d | Receipt, RUNNABLE, RUNNING, SUCCEEDED, one attempt, exit 0, 120176 ms from native start to stop | Pass |
| Queued cancellation | b819fe0d / d55e54b9 | Receipt, queued CancelJob, FAILED with the worker stop marker, zero attempts, mapped CANCELLED | Pass |
| Running termination | d5994bdb / 64e44c2f | Receipt, RUNNING, TerminateJob, FAILED with the worker stop marker, exit 137, mapped CANCELLED | Pass |
| Provider retry | CLI only / cdf76c4e | RUNNABLE, STARTING, SUCCEEDED. Two attempts on one job with ordered exits 42 and 0 | Pass |
| Lost receipt | 549746c3 / 945241f8 | One real submit. The test dropped the returned ID before the adapter saw it. UNCERTAIN with no identity, reconcile and cancel unavailable. The independent observer saw SUCCEEDED and exit 0 | Pass for safe hold |
| IAM status read | 7f5b967d | DescribeJobs allowed and denied on the same job under two restricted STS sessions | Pass |
| Submit scope | Policy simulation | IAM allowed the queue, job namespace and revision 1. An unregistered queue and revision 2 were implicitly denied | Simulation only |

The separately approved CLI retry test used a single submission override with two attempts. The container exited 42 on AWS_BATCH_JOB_ATTEMPT 1 and 0 on the next. This did not modify the definition. It is deliberately absent from the worker's parameter model. The fake adapter test confirms the resulting two exit codes stay under one Atlas identity.

The initial EC2 capacity could not register with ECS. The regional role simulation denied registration and polling. With owner approval the AWS-managed AmazonEC2ContainerServiceforEC2Role policy was attached to the instance role while preserving the existing policy. The regional permissions then evaluated to allowed and the original jobs progressed. All five test jobs were terminal at final inspection. Minimum and desired vCPUs had both returned to zero.

## Earlier local and release gates

The worker build, fake-client tests and native Spring profile replay test passed. Real local Kafka and PostgreSQL produced one SUBMITTING, SUBMITTED, SUCCEEDED sequence and one persisted identity across repeated delivery with a fake SDK client. The fixture observation with two attempts is illustrative. The locally built simulator image ID was `sha256:30c759a2e4ded97ec545ee8226e7491c2bf73bdb8ed6cb8c060926c0cebafac1`.

The original live tests used the adapter directly with the approved profile. A deployed production role, actual deny of SubmitJob under that role, automatic recovery without an ID, queue-state publication, native Glue coexistence, coordinator approval, production load and rollback sign-off remain outside this proof. Keep admission disabled.
