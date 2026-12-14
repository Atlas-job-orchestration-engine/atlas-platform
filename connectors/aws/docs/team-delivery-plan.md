# Atlas AWS connector team delivery plan

Each member works in their own checkout of `rishikknr/atlas`. Use one short-lived branch per work package and merge through PRs. The AWS connector is a family of six independently deployed workers. They use the same contracts and runtime libraries and each owns its Kafka group, command and observation topics, and attempt ledger.

## Ownership

| Member | Owns | Starts with | Picks up next |
| --- | --- | --- | --- |
| **1 · Shared platform and Lambda** | AWS-01–07 platform packages and both Lambda workers, AWS-11 and AWS-12. Coordinates the route contract and observation intake with Atlas core. | Agree on the adapter interface and fixtures. Make the shared runtime usable by a mocked native adapter. | Lambda sync, then Lambda async. Own shared Kafka, storage, auth, event ingress, CI and deployment templates. |
| **2 · ECS and Glue** | AWS-13 ECS and AWS-08 Glue | ECS `RunTask`, task identity, status mapping and mocked tests | Glue `StartJobRun` and `GetJobRun`. Lead the Glue reference demo and own both workers' sandbox records. |
| **3 · Batch and EC2 SSM** | AWS-09 AWS Batch and AWS-10 EC2 SSM | AWS Batch on an EC2 compute environment, including job queue and job-definition revision | EC2 SSM Run Command on one approved managed node. Lead the second-worker isolation demo and own both workers' sandbox records. |

**Batch on EC2** uses the Batch API and owns `workers/batch`. **EC2 SSM** runs a registered Systems Manager document against a managed EC2 node and owns `workers/ec2-ssm`. Their targets, identities, control semantics, and releases are separate. Batch on Fargate is a separate validation claim for the same Batch worker if the team adds it.

For AWS-14 native validation, each member tests and records evidence for their own workers. For AWS-15, Member 3 owns the multi-worker test, Member 2 supplies the Glue reference path, and Member 1 owns the coordinator hookup with Atlas core. Run the AWS–Snowflake dependency chain once the Snowflake owner provides a working target and verified evidence contract. For AWS-16, Member 1 coordinates the release, with all three members responsible for their own capacity measurements and runbooks. See [work packages](work-packages.md).

## Start in each member's checkout

```bash
git clone https://github.com/rishikknr/atlas.git atlas-platform
cd atlas-platform
mvn -B -ntp verify
```

Create only your own starter branch after cloning.

| Member | Starter branch | First build after changes |
| --- | --- | --- |
| 1 | `git switch -c feat/aws-01-worker-contract` | `mvn -B -ntp verify` |
| 2 | `git switch -c feat/aws-13-ecs-adapter` | `mvn -B -ntp -pl :atlas-aws-ecs -am verify` |
| 3 | `git switch -c feat/aws-09-batch-adapter` | `mvn -B -ntp -pl :atlas-aws-batch -am verify` |

Start follow-on branches from the latest `main` after the relevant shared PR merges. Suggested names are `feat/aws-03-worker-runtime`, `feat/aws-11-lambda-sync`, `feat/aws-12-lambda-async`, `feat/aws-08-glue-adapter`, and `feat/aws-10-ec2-ssm-adapter`. Each issue lists the owner, reviewer, owned paths, fixture version, dependency and exact acceptance command.

## First agreement together

1. Walk one request, one observation and one control message through [the fixtures](../../../connector-platform/contracts/src/main/resources/fixtures). Agree on the proposed v1 envelope, immutable target version, exact worker ID, and the `tenantId:jobRunId` key. Atlas core confirms which observation intake topology it will consume. [Route inventory](route-inventory.md)
2. Member 1 brings a small shared PR with the interface and test fixtures. Agree on how the runtime passes a trusted target binding and typed parameters, how adapters return scoped identity and sanitized evidence, and how cancel and reconcile results are represented. Include one acknowledged, one rejected, and one uncertain submission example. [Java contract ports](../../../connector-platform/contracts/src/main/java/io/atlas/platform/contracts)
3. Members 2 and 3 review the interface using ECS and Batch API response shapes. Record required changes in that PR. They can start target schemas, response mappings and fake SDK clients in their worker directories while the common PR is in review.
4. In parallel, request one approved sandbox target and scoped IAM binding for each first-wave mode. Record the cloud owner and blocker in the issue. Local fake-client and simulator work can continue while access is pending.

The current worker listener requires the simulator profile and restricts targets to the local fixture. The current ports are simulator-oriented. Member 1 owns generalizing that path for a native worker profile, including production target resolution, scoped credentials and evidence provenance. Until the shared seam lands, adapter PRs can verify native-response mapping with fake provider clients in their own module. Integrate through the shared runtime when the agreed interface is available.

## Responsibilities at the Kafka and adapter boundary

| Layer | Owns | Hands over |
| --- | --- | --- |
| **Atlas core and Member 1** | Authorize and create attempts. Pin the worker, target version, and destinations in the command transaction. Verify observation provenance, evidence and current attempt before applying business rules. | A routed request or control. A verified logical outcome for the DAG. |
| **Shared runtime, Member 1** | Validate and persist the Kafka command before acknowledging it. Own the durable inbox, attempt ledger, leases and fencing, control journal, quarantine and sequenced observation outbox. Execute native work away from the Kafka listener and retry transport safely. | A resolved registered target, typed parameters, attempt identity, and requested operation to the adapter. |
| **Adapter owner** | Implement native submit, observation, applicable cancel, and reconciliation. Classify provider errors, preserve scoped IDs, and return structured technical evidence to the runtime. | A structured receipt or observation with the native identity, technical state and bounded evidence. |

Use the existing worker-specific topic pair and consumer group pattern. Native AWS events enter through an approved worker ingress path and correlate against the persisted identity. Adapters use the shared runtime for Kafka publication and persistence. Atlas alone creates new logical attempts or advances the DAG. An uncertain native submit stays pinned and is reconciled or held for investigation. Replaying the Kafka record must preserve the existing attempt.

## What each person builds

### Member 1 · Platform, Kafka and Lambda

| Work | Deliverable and acceptance |
| --- | --- |
| Contract and Atlas seam | Versioned schemas, fixtures, target and capability descriptors, supported control outcomes and route mapping. Prove that a command pins one route and that wrong-topic, wrong-worker or stale-attempt observations cannot release a dependency. |
| Durable internal runtime | Separate Kafka ingestion, native API execution, and outbox dispatch. Prove duplicate delivery, commit-before-ack, expired-lease recovery, early cancel, broker interruption, stable event IDs, and worker/topic/database isolation. |
| Common platform | Scoped STS resolution, separate client retry policies for read and write operations, authenticated event ingress and reuse across workers, Compose and conformance, image release and per-worker deployment settings. Keep native IAM policies and evidence in the individual worker PRs. |
| Lambda sync | Use `Invoke(RequestResponse)` on the registered qualified function. Capture technical response and `FunctionError` independently of the business result. Cover bounds on call time and concurrency, lost response as uncertain, and explicit unsupported individual cancellation. |
| Lambda async | Use `Invoke(Event)` and keep HTTP 202 at accepted/nonterminal. Correlate the approved destination or app execution ledger to the attempt and qualifier. Cover success, failure, duplicates, missing or wrong-source evidence, and explicit unsupported individual cancellation. |

**Handoff to Members 2 and 3:** versioned contract and fixtures, port signature and output examples, one agreed method of injecting fake/native clients, the target binding model, and commands for running the common checks. Pair-review the first adapter integration before expanding the shared implementation. [Runtime](../../../connector-platform/worker-runtime) · [Testkit](../../../connector-platform/testkit) · [Lambda sync](../workers/lambda-sync) · [Lambda async](../workers/lambda-async)

### Member 2 · ECS and Glue

| Worker | Implement | Prove |
| --- | --- | --- |
| **ECS** | `RunTask`, `DescribeTasks`, scoped task events where configured, and `StopTask`. Validate the registered cluster, task definition revision and required containers. Persist cluster/task identity and a deterministic client token for an identical request. | Task and failure-entry handling, documented token replay scope and window, required container exit-code mapping, and actual terminal evidence after authorized stop. |
| **Glue** | `StartJobRun`, `GetJobRun`, optional job-state events, and `BatchStopJobRun`. Persist account, region, job name and `JobRunId`. | Receipt through terminal evidence, native failure reason, authorized stop when supported, and a lost response that remains uncertain unless the original run can be uniquely identified. |

Own parameter and target schemas, capability descriptors, AWS client configuration, evidence mappings and the two sets of tests. Use the existing Glue-plus-Batch Compose setup as the first cross-worker handoff. [ECS](../workers/ecs) · [Glue](../workers/glue)

### Member 3 · Batch on EC2 and EC2 SSM

| Worker | Implement | Prove |
| --- | --- | --- |
| **Batch** | `SubmitJob`, `DescribeJobs`, job state events where configured, `CancelJob` for supported queued states and `TerminateJob` for active jobs. Pin the registered queue and job-definition revision. | Scoped job ID, queue/running/terminal facts where observable, native retry attempts preserved under one Atlas attempt, queued and active stop behavior, and conservative handling of an ambiguous submit. |
| **EC2 SSM** | `SendCommand`, `GetCommandInvocation`, and `CancelCommand` with an approved versioned document and one registered managed node. Persist command ID, managed-node ID and plugin where applicable. | Invocation-level terminal status and plugin exit evidence, eventual visibility on initial lookup, denial of an unregistered document or node, actual outcome after cancel, and conservative handling of a lost send response. |

Own parameter and target schemas, capability descriptors, AWS client configuration, evidence mappings and the two sets of tests. Lead the independent worker drill by restarting or pausing Glue while Batch keeps processing. [Batch](../workers/batch) · [EC2 SSM](../workers/ec2-ssm)

## Integration checkpoints

| Checkpoint | Each person brings | Exit gate |
| --- | --- | --- |
| **1. Agree the interface** | M1 publishes the contract PR. M2 and M3 contribute ECS and Batch fixture cases. | All three can name the input, receipt, owner, and error classification. Core has reviewed the routing proposal before actual Atlas wiring. |
| **2. Develop independently** | M1 hardens the shared path and then starts Lambda sync. M2 delivers ECS fake-client cases. M3 delivers Batch fake-client cases. | Adapter unit tests run from each worker module without cloud access. Changes to a common port go through one shared PR. |
| **3. Prove shared runtime** | M2 supplies Glue, M3 supplies Batch, M1 runs Mock Atlas through real local Kafka and PostgreSQL. | Both workers process concurrently on distinct topics and state. Restart one, keep the other moving, replay the same attempt and verify observable recovery and no second unsafe submission. |
| **4. Validate native modes** | Each owner runs their approved sandbox, records sanitized evidence and publishes independently versioned worker images when accepted. | Native allow/deny tests, identity correlation, technical terminal evidence, uncertainty handling and applicable controls are proven for each claimed mode. Use Glue as the reference sandbox slice when its access is ready. |
| **5. Integrate with Atlas** | M1 and the Atlas core reviewer connect the actual coordinator. M2 and M3 bring two native workers and accepted fixtures. | Demonstrate that technical receipt alone never releases a dependent job. Verify route provenance and business criteria first. Run AWS–Snowflake only when the Snowflake route and owner are ready. |
| **6. Release approved routes** | The integration lead publishes the evidence matrix and release record. Each member signs off on their own workers. | Confirm the tested image digest, target and contract versions, migration compatibility, recovery, operational ownership and documented route enablement. |

Run the existing baseline from the repo root on a machine with Docker running. This smoke test expects the Compose Glue and Batch simulator workers and covers only the documented simulator cases. Add the pause/restart and broker outage drills as integration tests before claiming recovery acceptance.

```bash
docker compose -f connectors/aws/compose/compose.yaml up -d --build
./connectors/aws/integration-tests/run-smoke.sh
docker compose -f connectors/aws/compose/compose.yaml down
```

## How to coordinate each day

- Hold a 10-minute daily check-in. Each person reports the last verified result, the next test, the blocker and the person needed to unblock it.
- Keep one implementation issue active per member. Open draft PRs as soon as the intended interface and representative fixture are visible. Cross-review in a ring. Member 2 reviews Member 1, Member 3 reviews Member 2, and Member 1 reviews Member 3. Request Atlas core review for contract or coordinator changes.
- In the issue, track the worker, owner, PR, fixture or contract version, latest passed gate, link to evidence, and remaining blocker. Record sandbox IAM or upstream Atlas dependencies separately from implementation status.
- Rotate one integration lead at each checkpoint. That person runs the full reactor and the two-worker demo, captures results, and records which routes are eligible for the next gate. Each member remains the owner of their assigned code and evidence.
- Keep shared modifications in the shared PR. Worker PRs link to it and name the tested version. After it merges, update the worker branch from `main` and rerun the affected module and contract checks.

## Deliverables to accept

| Deliverable | Required content |
| --- | --- |
| **Per adapter** | Reviewed PR, buildable image, capability descriptor, target/parameter schemas, sanitized request and response fixtures, status and error mapping, mocked tests, and README with approved setup, validation and cleanup. |
| **Per worker configuration** | Image digest, contract and target versions, owned Kafka group and topics, database boundary, scoped runtime IAM principal, event ingress where applicable, and a readiness and rollback procedure. |
| **Per native test run** | Sanitized attempt and native identity, command and observation sequence, actual terminal result, allowed and denied IAM cases, uncertain/recovery case, tested cancellation or explicit unsupported result, and reproducible commands. |
| **Per integration release** | Tested worker roster, PR and CI links, conformance and recovery results, coordinator proof, migration and rollback record, operational owner, and stated readiness for every route. |

Track **designed → simulator-tested → native-validated → Atlas-integrated → production-approved** per execution mode. Record each unavailable test as blocked with its dependency. A worker can be packaged and delivered at an earlier stage while native routing stays disabled. [Evidence template](evidence/README.md) · [Runbooks](runbooks/README.md)

## Copy-ready briefs for each member's coding agent

### Member 1

> Work in my checkout of `rishikknr/atlas` on `feat/aws-01-worker-contract`. Read this team plan, ADR 0001, the route inventory and the connector standard. Inspect the current contract and simulator assembly. Propose one small shared PR with versioned worker contracts and fixtures, including the resolved target, submission identity, and cancel/reconcile outcomes. Preserve the per-worker Kafka topology and Atlas attempt authority. Leave worker-specific ECS, Glue, Batch and EC2 SSM implementations to their owners. Run the full Maven reactor and list the exact handoff the other two members can use. Then take the shared durable runtime and Lambda sync and async as separate work-package branches.

### Member 2

> Work in my checkout on `feat/aws-13-ecs-adapter`. Read this team plan, the current route contract and `connectors/aws/workers/ecs/README.md`. Implement the ECS native adapter and local fake-client tests in the ECS worker. Add the registered target and parameter schemas, scoped task identity, safe token reuse within verified conditions, required-container exit mapping and stop evidence. Use the shared ports and record any contract conflict for Member 1. Run `mvn -B -ntp -pl :atlas-aws-ecs -am verify`. Open the Glue work package on a separate branch after the first ECS PR is reviewable. Capture sandbox evidence only against approved targets.

### Member 3

> Work in my checkout on `feat/aws-09-batch-adapter`. Read this team plan, the current route contract and `connectors/aws/workers/batch/README.md`. Implement the Batch native adapter for the registered EC2-backed queue and job-definition revision. Include scoped job ID, status and native retry mapping, queued versus active stop behavior, and ambiguous submit handling with fake-client tests. Use the shared ports and record any contract conflict for Member 1. Run `mvn -B -ntp -pl :atlas-aws-batch -am verify`. Take EC2 SSM on a separate branch for approved single-node Run Command and own the Glue/Batch isolation test with Member 2. Capture sandbox evidence only against approved targets.

## Design sources

- [Atlas Universal Connector Development Standard](../../../connector-platform/contracts/docs/Atlas_Universal_Connector_Development_Standard.md)
- [Atlas AWS Kafka Worker Implementation Plan](https://chatgpt.com/library?file_id=libfile_ab660c8383f881918e462c40ab906dca&account_id=personal)
