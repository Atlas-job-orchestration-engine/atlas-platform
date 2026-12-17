# Register and trace one AWS job

Use one JSON file per job definition. Run from the **atlas-platform repository root** with Java 21 and Maven 3.9+. The default walkthrough is offline. `--aws`, `--aws-kafka`, and `--broker-native` can start a real job and incur charges or change workload data. `--live` runs the local simulator.

## Publish a command to MSK and follow its observations

Run from a host that can reach the private brokers on TCP 9098, with an IAM identity authorized on the pilot Kafka topics. Set `ATLAS_KAFKA_BOOTSTRAP_SERVERS` to the `BootstrapBrokerStringSaslIam` returned by `aws kafka get-bootstrap-brokers`. For a local Compose broker, set `ATLAS_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:39092` and `ATLAS_KAFKA_AUTH=plaintext`.

For MSK IAM, the CLI uses `kafka-cluster:Connect` and `kafka-cluster:WriteDataIdempotently` on the cluster. Grant `DescribeTopic` on both selected topics, `WriteData` on the command topic, and `ReadData` on the observation topic. The demo also reads the command topic and writes the observation topic, so grant read and write access to both demo topics for that mode.

```bash
cli=./connectors/aws/integration-tests/src/test/cli
"$cli/atlas" --broker-demo "$cli/examples/batch.json"
"$cli/atlas" --broker "$cli/examples/batch.json"
```

- `--broker-demo` uses `atlas.test.msk.command.v1` and `atlas.test.msk.observed.v1`. The CLI reads the command back, generates simulated observations, and consumes them from Kafka. Both topics must exist. This mode works with only a broker running.
- `--broker` writes a simulator request to the adapter’s registered command topic and prints observations from its observation topic. A simulator worker must be running against the same broker.
- `--broker-native` takes a trusted, filled registration and sends a command to the deployed native worker. A matching worker and target registration must already be in place. The command can start a real job and incur charges. It exercises the worker’s Kafka boundary directly.

The CLI prints the request JSON, the Kafka acknowledgment, and the matching observation JSON with its sequence and status. It starts reading from the observation topic’s current end before publishing and leaves existing consumer offsets alone. Set `ATLAS_KAFKA_WAIT_SECONDS` to override the 90-second simulator or 15-minute native wait. If a run times out, use the printed attempt ID to check the original execution before retrying.

## Run one real AWS job

Use a trusted, filled registration and an approved AWS CLI v2 profile. Run from this CLI directory. The file path below assumes you saved your own ECS registration under `templates/ecs.json`. That local filename is ignored by Git. A fresh checkout includes `templates/ecs.blank.json` to fill in. You can omit the final file path for one interactive prompt.

```bash
cd connectors/aws/integration-tests/src/test/cli
unset AWS_PROFILE
./atlas --aws-profiles templates/ecs.json
```

This optional command checks each configured profile using its normal login mechanism and STS GetCallerIdentity. Use it only for profiles you are authorized to check. It prints an exact `export AWS_PROFILE=...` line for each match to the source role account or the exact registered local IAM user. Run the line for the intended profile in the same terminal, then verify both roles.

```bash
./atlas --aws-check templates/ecs.json
```

The check validates the file, resolves the selected profile via `aws configure export-credentials`, calls regional STS, and checks the source and target role chain. The target check obtains a session with a deny-all policy and discards it. It verifies trust only. It cannot prove that RunTask, image pulls or networking will work. If your profile uses IAM Identity Center, sign in first with `aws sso login --profile "$AWS_PROFILE"`. The first run needs Maven access to the selected worker's SDK.

**Choose one run command.** Each invocation creates a fresh attempt. Running both submits two jobs.

For the Kafka and PostgreSQL trace, start Docker Desktop and run

```bash
./atlas --up-aws
./atlas --aws-kafka templates/ecs.json
```

The CLI saves the registration in a session-private table, publishes the reference on `atlas.test.aws.request.v1`, consumes its exact offset, and fetches the versioned registration. A one-shot listener in the test process consumes only its own message on `atlas.test.native.execution.command.aws.ecs.v1`. It calls the worker's real native adapter and publishes and reads back AWS observations on `atlas.test.native.execution.observed.aws.ecs.v1`. The dedicated topics keep these commands away from deployed workers and simulators. This tests the native adapter, local routing and Kafka transport. It does not run the production coordinator, worker ledger, outbox, consumer group or SQS pollers. Keep the local broker private. Observation records can contain native ARNs and selected result fields.

For a direct AWS run without Docker, Kafka or PostgreSQL, use

```bash
./atlas --aws templates/ecs.json
```

Both paths preserve the registered tenant, target, versions and parameters. They ignore `simulationScenario`. A failure never switches to a simulator. The CLI prints the attempt and token before dispatch. An uncertain outcome, interruption or timeout may leave work running. Check the original execution before any new run.

| Adapter | What the CLI submits and verifies |
|---|---|
| ECS | One Fargate task using the pinned revision, subnets and security groups. Public IP assignment is disabled. Provide NAT or private endpoints for image pulls, logging and other dependencies. The RunTask receipt gives the task ARN. DescribeTasks must confirm STOPPED with EssentialContainerExited and exit code zero for every required container before SUCCEEDED. A short task may finish between polls. |
| Batch and EC2 SSM | The native adapters submit the registered Batch revision or the fixed 15-second SSM smoke command. The CLI uses their read-only reconciliation methods to check completion. |
| Lambda sync | Calls the versioned function and reports the adapter's result. Even dryRun sends a real invocation. |
| Lambda async | Reports acceptance only. Check final evidence at the configured destination. The CLI never drains your queue. |
| Glue | Simulator only. Real submission is rejected. |

Polling uses a five-second interval and a 15-minute observation window. To recover an ECS run, open ECS → Clusters → the registered cluster → Tasks, include stopped tasks and match the printed ARN. If the response was lost, use the printed token as `startedBy` with an approved read profile, then check stopped tasks and CloudTrail RunTask history as needed. An empty running-task list does not prove the job was never submitted.

### Local Atlas with an ECS task in a team account

For an approved sandbox test using a local IAM user, make a private copy of the registration in `templates/ecs.local.json`. Replace the single `aws.sourceRoleArn` field with `aws.sourceUserArn` set to the full IAM user ARN from STS GetCallerIdentity. Use exactly one source field. Keep `aws.accountId`, `aws.roleArn`, the pinned task definition, cluster, network and pass roles in the team account. Keep the approved external ID reference if required. The profile for the team account can stay with its owner.

The CLI checks the exact user ARN. With long-lived profile credentials it calls STS GetSessionToken to obtain temporary source credentials for the test process. An existing session for the same IAM user is reused. The worker then assumes the team target role with a scoped policy. Only that role calls ECS. An incorrect source registration or a denied role assumption stops execution. There is no automatic switch to another identity. For role or SSO sessions, continue using the approved source role flow with `aws.sourceRoleArn`.

1. Run `./atlas --register templates/ecs.local.json` for an offline preview. The caller's IAM administrator should verify `sts:AssumeRole` on the exact target ARN. The team should check its sandbox role's effective permissions before authorizing a new principal. That principal can assume the role outside this CLI too. Use a dedicated restricted test role if the existing role has broader permissions.
2. The team role owner can merge a statement into the target trust policy for the approved caller. Preserve all existing trust, MFA and external ID requirements. Never modify the worker task role or workload execution role to add local login access. Use your team's infrastructure management process where applicable.
3. The team role needs `ecs:RunTask` for the pinned definition on the approved cluster, `ecs:DescribeTasks` for its tasks and `iam:PassRole` for the exact task and execution roles passed to ECS. The one-shot CLI polls ECS and does not require queue deletion or task cancellation permissions.
4. With the approved local profile selected, run `./atlas --aws-check templates/ecs.local.json`. For a Kafka test, run `./atlas --up-aws` then `./atlas --aws-kafka templates/ecs.local.json`. Each real invocation can start a separate task.

### Troubleshoot AWS role access

- **Different caller and source accounts** — check that you chose the intended profile. IAM GetRole searches only the account of its caller. NoSuchEntity in another account says nothing about the registered role. For intentional cross-account access the caller needs permission on the source role ARN and the source role must trust the caller. Check any conditions, permission boundaries and organization policies.
- **GetCallerIdentity failed** — verify the selected profile and connectivity with `aws sts get-caller-identity --region YOUR_REGION --profile "$AWS_PROFILE"`.
- **AssumeRole into aws.sourceRoleArn failed** — the profile must already be using that role or have `sts:AssumeRole` on it and be trusted by it. An ECS task role often trusts only the ECS service. Use a dedicated, approved sandbox source role for local testing if needed. Keep production trust unchanged.
- **AssumeRole into aws.roleArn failed** — run `./atlas --register templates/ecs.json` and review the target trust, source permissions and external ID with the IAM owner. The adapter assumes the registered target with its own scoped policy. The profile is never used as a fallback for workload APIs.
- **ECS access denied** — check the exact cluster and task definition, and include every task and execution role required by the revision in `passRoleArns`. Verify `iam:PassRole` for the ECS tasks service. For a task that was accepted but could not start, inspect its stopped reason, networking and image pull permissions in ECS.

## Offline preview

From the repository root, run

```bash
cli=./connectors/aws/integration-tests/src/test/cli
"$cli/atlas"
```

At the single **Registration JSON file** prompt, enter the sample path printed on screen or the path to your own file. Paths can be absolute, relative to your original working directory or start with `~/`. Alternatively, pass the file directly. Each run generates new execution identifiers.

```bash
"$cli/atlas" "$cli/examples/batch.json"
"$cli/atlas" --register "$cli/examples/batch.json"
```

The first command models the trigger, registration lookup, worker command, listener group and observations. The second prints the three IAM policy drafts, worker registry, Atlas target snapshot and native command preview for review. It does not publish or permanently register anything.

## Choose your file

| Workload | Job type | Filled example | Copy and fill |
|---|---|---|---|
| AWS Batch on EC2 | `AWS_BATCH_JOB` | [Batch example](examples/batch.json) | [Batch template](templates/batch.blank.json) |
| EC2 Systems Manager | `EC2_SSM_COMMAND` | [SSM example](examples/ec2-ssm.json) | [SSM template](templates/ec2-ssm.blank.json) |
| ECS Fargate | `ECS_RUN_TASK` | [ECS example](examples/ecs.json) | [ECS template](templates/ecs.blank.json) |
| Lambda synchronous | `LAMBDA_SYNC` | [Sync example](examples/lambda-sync.json) | [Sync template](templates/lambda-sync.json) |
| Lambda asynchronous | `LAMBDA_ASYNC` | [Async example](examples/lambda-async.json) | [Async template](templates/lambda-async.json) |
| Glue simulator | `GLUE_ETL_JOB` | [Glue example](examples/glue.json) | [Glue template](templates/glue.json) |

The examples use fictitious accounts and sample Atlas references. Copy the matching template outside the checkout to keep your real configuration out of Git and Docker build contexts. This example creates a private file without overwriting an existing copy.

```bash
mkdir -p "$HOME/atlas-registrations"
cp -n "$cli/templates/batch.blank.json" "$HOME/atlas-registrations/daily-report.json"
```

Open the copy, replace each empty string, fill array entries and review the defaults. Keep fixed values such as the job type and SSM template. Save as UTF-8 JSON without comments or trailing commas, up to 1 MiB. Do not put passwords, access keys, session tokens, actual external IDs, arbitrary commands or business data in these files. Test output may contain account and resource identifiers. Use synthetic names in shared logs.

```bash
"$cli/atlas" --register "$HOME/atlas-registrations/daily-report.json"
"$cli/atlas" --offline "$HOME/atlas-registrations/daily-report.json"
```

## Common registration fields

Atlas identifiers and policy references in this test format are 1–128 letters, digits, periods, underscores or hyphens. Use actual approved identifiers from your team for onboarding. The CLI checks syntax and scope locally. It cannot verify resource existence, ownership, policy contents or effective IAM permissions.

| Field | What to enter and where to get it |
|---|---|
| `schemaVersion`, `jobType` | Keep version 1 and the job type from the selected template. The route catalog supplies worker, topic, route version and group. |
| `tenantId`, `applicationId` | Atlas tenant and authorized application IDs from the platform owner. These are separate from the AWS account number. |
| `nodeId` | Stable node name from the application DAG, for example `daily-report`. |
| `jobDefinitionVersion` | Positive Atlas job revision from the workflow owner. Increase when the job definition changes. |
| `effectivePriority` | Priority label from scheduling policy. The current worker records it without scheduling by priority. |
| `submissionDeadlineSeconds` | Allowed time to start submission, 1–86,400 seconds. This test computes the absolute timestamp when it builds the command. It does not limit the provider's runtime. |
| `targetRef`, `targetVersion` | Atlas target alias and positive immutable version from the connector owner. Create a new version for a changed role, resource, queue or execution setting. Both Atlas version fields accept 1–1,000,000. |
| `parameterSchemaRef` | Approved parameter schema ID from the worker owner. The worker schemas are in `connectors/aws/workers/<worker>/schemas` for the five native implementations. |
| `observationPolicyRef` | Policy ID defining which completion evidence the connector owner accepts. |
| `exitCriteriaRef` | Business exit rule ID from the application owner, for example the rule checking record counts. This CLI does not evaluate those rules. |
| `parameters` | Defaults for this test run. Lambda takes a business date and optional boolean. Every other current test template uses `{}`. |
| `simulationScenario` | Optional, ignored in AWS modes. For simulation choose `succeed` (default), `fail`, `reject` or `uncertain`. The last produces UNKNOWN. Reconcile an uncertain real submission before retrying. |

Atlas generates event, workflow run, job run, attempt, correlation, causation and idempotency identifiers. Leave them out of the file. Never copy a previous run's command into a registration.

## AWS values and IAM

Skip this section for Glue. Glue has a simulator only, so its JSON omits `aws`. All other templates require the following values under `aws`.

1. **Identify the workload account and region.** Use the AWS account menu and region picker, or run `aws sts get-caller-identity --profile YOUR_WORKLOAD_PROFILE --query Account --output text`. Enter `accountId` as a quoted 12-digit string and `region` as the region code, for example `us-east-1`. The CLI infers the AWS partition.
2. **Find the source identity.** Open the Atlas worker's ECS task definition revision and copy the Task role ARN into `sourceRoleArn`. It is the worker identity that calls STS. The execution role is used for tasks such as pulling the container image. An administrator can also find the worker role under IAM → Roles → role name → Summary. A source role can be in another account in the same partition.
3. **Choose the target identity.** In the workload account, open IAM → Roles. Copy an approved target role ARN into `roleArn`. For a new role, agree the role path and name, use its intended ARN for the preview and confirm the final ARN after creation. Use the approved Atlas credential alias for `credentialRef`. This alias is an Atlas reference, never a secret.
4. **Set the external ID reference.** If the trust policy requires an external ID, put the worker environment variable name in `externalIdRef`, for example `ATLAS_EXTERNAL_ID`. Have the operator inject its value securely. Use JSON `null` or omit the field only when the trust arrangement does not require it. Only AWS modes resolve this variable. In those modes use an environment variable name starting with `ATLAS_`.
5. **Fill the resource and configuration** using the worker table below. Then run `--register` on the file. For a new role, the workload administrator can use IAM → Roles → Create role → Custom trust policy. The first draft belongs in the target role's trust relationship. Replace the external ID placeholder securely. The second grants the source identity `sts:AssumeRole` on the exact target role. The third is the target role's action policy. Use IAM → Roles → Permissions → Add permissions → Create inline policy → JSON for reviewed permissions, or use your infrastructure pipeline. Verify granted and denied cases before onboarding.
6. **Restrict evidence delivery.** Find `eventQueueArn` in SQS → Standard queue → Details → ARN. Each configured target needs its own queue in the target account and region. Restrict sending to the approved rule or writer, require TLS and grant the worker receive/delete on that queue. Sender policies, KMS grants and any service execution roles are separate from the three drafts.

## Worker configuration

All fields in this table except `resourceArn` and `parameters` are inside `aws.configuration`. Copy the full ARN from AWS wherever a field ends in Arn. Retain the exact numeric revisions used by your registered workload.

| Worker | Where to find the fields | Permissions and evidence |
|---|---|---|
| Batch | AWS Batch → Job queues → enabled queue ARN as `resourceArn`. Job definitions → active revision ARN as `jobDefinitionArn`. Compute environments → the queue's single enabled EC2 environment ARN as `computeEnvironmentArn`. | SubmitJob, DescribeJobQueues, DescribeComputeEnvironments, DescribeJobs, CancelJob and TerminateJob. Register a dedicated `eventQueueArn` receiving Batch Job State Change events for that queue and revision. |
| EC2 SSM | Systems Manager → Fleet Manager → online Linux managed node. Use the EC2 instance ARN as `resourceArn`. Keep AWS-RunShellScript version 1, plugin aws:runShellScript and sleep-15 exactly as shown. | SendCommand, GetCommandInvocation and CancelCommand. Configure invocation notifications on `eventQueueArn`. The node requires SSM Agent and an instance role. The current adapter only sleeps 15 seconds. The IAM document permits more than this smoke test, so isolate the node. |
| ECS | ECS → Clusters → cluster ARN as `resourceArn`. Task definitions → active revision for `taskDefinitionArn`, `requiredContainers` and `passRoleArns` (the workload task and execution roles). VPC → Subnets and Security groups for private `subnets` and `securityGroups` in the same VPC. | RunTask, DescribeTasks, ListTasks, StopTask and PassRole scoped to ECS tasks. Use 1–10 required container names, 1–2 roles, 1–16 subnets and 1–5 security groups. Optionally add `eventQueueArn` for raw task events. Omit if using polling only. |
| Lambda sync | Lambda → Functions → Versions → numeric version ARN as `resourceArn`. Ask the function owner for numeric or boolean `resultFields` (0–8), `invokeTimeoutSeconds` (1–30) and `evidenceTimeoutSeconds` (1–604,800). | InvokeFunction on the exact version. An optional `eventQueueArn` requires an approved application ledger writer for lost responses. |
| Lambda async | Same version and field rules as sync. Set `eventQueueArn` to the dedicated queue configured on that version for both success and failure destinations. | InvokeFunction plus queue receive/delete for the worker. The function execution role needs permission to send destination records. HTTP 202 confirms acceptance only. |

For Lambda, set `parameters.businessDate` to a real date in YYYY-MM-DD form from your processing calendar. `parameters.dryRun` is an optional boolean understood by the function. The function itself must honor this flag.

## Local Kafka and PostgreSQL simulator test

Start Docker Desktop and use a dedicated local Compose stack. The launcher extends the existing `atlas-aws-local` project, adding missing test databases and roles and restricting public database access. It uses Kafka at `127.0.0.1:39092` and PostgreSQL at `127.0.0.1:45432`. Start only the worker being tested, or run `--up` for all six. Allow the worker to initialize before publishing.

```bash
"$cli/atlas" --up batch
"$cli/atlas" --live "$cli/examples/batch.json"
```

1. The CLI validates the JSON and stores it in a PostgreSQL temporary table for this session. The router publishes a test-only `TEST_JOB_REQUESTED` trigger on `atlas.test.aws.request.v1`. Its registration key contains the tenant, application, node, job version, job type, target reference and target version.
2. The test router consumes the exact partition and offset, verifies the key and payload, and reads the matching registration from PostgreSQL. It rejects a missing or changed binding. The AWS configuration and IAM roles stay off Kafka.
3. The router passes the resolved job to `CoordinatorStore` using the local simulator identity. The worker receives `EXECUTION_REQUESTED` on its own command topic. The same job run ID links the original tenant key to the local simulator key. The command's causation ID points to the trigger. The simulator takes only the scenario as parameters.
4. The CLI displays broker acknowledgments, the expected listener and consumer group, worker ledger receipt, observation payloads, sequence checks, coordinator intake decisions and group offset verification. A technical outcome never advances a real DAG here.

The temporary registration disappears when the CLI closes. Worker ledger records may remain. The production native worker still loads an operator-controlled registry at startup, resolves the approved target in memory and saves its snapshot to PostgreSQL. This test adds no production registration API or persistent database migration.

Use `"$cli/atlas" --down` to stop the shared local project after testing. The PostgreSQL volume is retained. For an interrupted live run, inspect its job and attempt IDs before repeating it. The existing `--load 200000` offline benchmark and `--probe batch 20 5` local simulator probe remain available independently of the registration flow.
