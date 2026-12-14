# AWS team work packages

Core and worker owners agree on v1 contracts and the evidence gates before enabling a native route.

| ID | Work package | Starting path | Acceptance evidence |
| --- | --- | --- | --- |
| AWS-01 | Contracts and topology | [Contracts](../../../connector-platform/contracts) | Atlas-approved routed schemas, fixtures and ACL decisions |
| AWS-02 | Atlas route and intake | [Coordinator](../../../atlas-execution-coordinator/routing-and-intake) | Atomic pinned request outbox and trusted observation source checks |
| AWS-03 | Shared worker runtime | [Runtime](../../../connector-platform/worker-runtime) | Durable offsets, inbox/outbox, recovery, fencing and controls under Kafka and PostgreSQL |
| AWS-04 | STS and service clients | [Auth](../common/auth) | Narrow role bindings, refresh, isolation, deny tests and safe submit retries |
| AWS-05 | Event ingress and polling | [Event support](../common/event-support) | Authenticated source, exact correlation, early-event buffering and rate limits |
| AWS-06 | Per-worker deployment | [Infra](../infra) | Separate workload roles, database principals, topic ACLs, health and rollback |
| AWS-07 | CI and conformance | [Testkit](../../../connector-platform/testkit) | CI verifies compatibility, image build and local scenarios |
| AWS-08 | Glue reference | [Glue](../workers/glue) | JobRunId, technical evidence and uncertain-submission case |
| AWS-09 | Batch | [Batch](../workers/batch) | Job ID, queue/terminal evidence, native retry mapping and stop cases |
| AWS-10 | EC2 SSM | [EC2 SSM](../workers/ec2-ssm) | Approved document, singleton target, invocation evidence and deny case |
| AWS-11 | Lambda sync | [Lambda sync](../workers/lambda-sync) | Function error, lost response and business evidence separation |
| AWS-12 | Lambda async | [Lambda async](../workers/lambda-async) | 202 nonterminal, trusted destination correlation and missing evidence |
| AWS-13 | ECS | [ECS](../workers/ecs) | Client-token replay, task failures and required-container exit evidence |
| AWS-14 | Native sandbox | [Target accounts](../infra/target-account) | Scoped allow/deny results and sanitized native receipts by mode |
| AWS-15 | Mixed technology validation | [Integration tests](../integration-tests) | Parallel worker isolation and verified AWS–Snowflake dependent release |
| AWS-16 | Production operations | [Runbooks](runbooks) | Measured thresholds, drain and rollback, alerting and on-call handoff |

Start with the routed contract, runtime, and Glue reference slice. Onboard the second worker through local and approved native evidence. Add further modes and the AWS–Snowflake chain once the corresponding worker and coordinator paths are wired.
