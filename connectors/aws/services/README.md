# Atlas AWS connector pilot

The Mumbai pilot runs nine independent ECS services in `atlas-aws-demo-jobs`. Each image contains the selected service and the shared Python wire and transport code. The adapters run independently of the console and connector. The existing Java simulator and native test commands have their own per-worker topics.

| Service | Reads | Sends |
| --- | --- | --- |
| `console` | Job registrations and `atlas.execution.observed.aws.v1` | `atlas.execution.command.aws.v1` |
| `connector` | Shared AWS commands and DynamoDB registrations | One keyed record to the selected internal topic, or a rejection observation |
| `batch` | `atlas.internal.aws.batch.v1` and the registered job | Batch SubmitJob and a submission observation |
| `ec2-ssm` | `atlas.internal.aws.ec2-ssm.v1` and the registered job | A fixed 15-second SSM command and a submission observation |
| `lambda-sync` | `atlas.internal.aws.lambda-sync.v1` | RequestResponse invocation, acknowledgment and terminal result from the response |
| `lambda-async` | `atlas.internal.aws.lambda-async.v1` | Event invocation and acknowledgment. A Lambda destination supplies the terminal event |
| `glue` | `atlas.internal.aws.glue.v1` | StartJobRun on a dedicated Python shell job |
| `ecs` | `atlas.internal.aws.ecs.v1` | RunTask on a pinned one-off task definition with an idempotent client token |
| `observer` | EventBridge events via SQS `atlas-pilot-status` and the saved native identity | Correlated execution observations to the shared topic |

The command, observation and six adapter topics share one private Apache Kafka KRaft broker at `172.31.65.223:9098`. Each topic has three partitions, one replica and a `tenantId:jobRunId` key. Clients use TLS and per-service SCRAM-SHA-512 credentials with topic and group ACLs. The adapters load configuration and the expected task role ARN from `atlas-pilot-jobs`. The ECS credential provider supplies temporary credentials. Commands carry only the job reference, versions, parameters and execution identity.

## Test an execution

Use the AWS CLI and Session Manager plugin with the `atlas-demo` profile. From this directory, run `./tunnel` and open [the console](http://127.0.0.1:18765). The console listens on the task's loopback interface. The tunnel needs an active ECS Exec agent and permission to start an SSM port forwarding session. Restart the tunnel after a console deployment or session expiry.

Choose **Register jobs** to load a Mumbai template or an approved external account from the account/region target picker. Upload a JSON file or paste an array of up to 50 jobs. Keep the AWS binding from the selected template, or upload the approved cross-account handoff. A changed definition needs a new version. Select a saved job to review the generated request. **Produce command** sends that exact draft once. Expand terminal rows to read the full Kafka payloads.

The CLI uses the same private console API. With the tunnel open, run these commands from a second terminal.

```sh
./atlas templates > /tmp/atlas-jobs.json
./atlas register /tmp/atlas-jobs.json
./atlas jobs
./atlas preview JOB_ID
./atlas run JOB_ID
./atlas history
./atlas watch RUN_ID
```

Replace JOB_ID with a returned registration ID. Each run creates a new attempt and triggers a real AWS operation. Use watch to resume an existing run. The pilot Batch definition runs a short sleep on Fargate. The EC2 test uses AWS-RunShellScript on the Mumbai demo instance.

### Approve a cross-account target

Use the [AWS job guide](../docs/cross-account-onboarding.md) to collect the handoff and save it outside version control. From this directory, the Atlas operator runs `AWS_PROFILE=atlas-demo python3 infra/register_target.py HANDOFF.json` and enters the assigned external ID. The script records the immutable account/region/job binding, grants the assigned worker scoped STS access, and provisions event reception. The target account administrator runs `AWS_PROFILE=TARGET_PROFILE python3 infra/configure_target_account.py HANDOFF.json` with the same external ID. That script configures the workload role and, where needed, EventBridge forwarding using `AtlasEventForwarderRole` to `arn:aws:events:ap-south-1:117889972903:event-bus/atlas-pilot-cross-account`.

### Live verification

With the tunnel open, use the following command from this directory to register and run six **real, billable** test jobs concurrently. Select fewer by passing just the requested adapter names.

```sh
python3 infra/smoke.py batch ec2-ssm lambda-sync lambda-async glue ecs
```

The smoke runner checks the internal route, worker, attempt, event sequence and terminal evidence against AWS records. It exits unsuccessfully if any selected adapter lacks verified native success. The two Lambda targets log the attempt and Lambda request ID. Lambda Sync also validates the echoed result and function error flag. Lambda Async treats 202 as acceptance and correlates the destination by attempt ID. Glue uses the native run ID. ECS filters on cluster, task definition and attempt, then checks the essential container exit code. Stopping a task alone does not imply success.

The Glue fixture requires the account to allow Glue job creation and execution. If organization policy denies these operations, obtain the organization's authorization, rerun `python3 infra/fixtures.py`, then run `python3 infra/smoke.py glue`. An adapter submission rejection is visible in the console even when Glue cannot start.

## Operate the pilot

The environment-specific settings live in [pilot.py](infra/pilot.py). The deployment expects the Atlas VPC, private Kafka broker, client security group, demo EC2 instance and ECS cluster in the pilot account. Use Python 3.12+, boto3 from requirements.txt, and Docker with ARM64 build support. The following operations create billable resources. The operator recipe for the private broker is in the [Kafka runbook](../docs/runbooks/private-kafka.md).

```sh
python3 infra/pilot.py setup
python3 infra/bootstrap_ci.py
python3 infra/deploy.py console observer connector batch ec2-ssm
python3 infra/deploy.py --bootstrap-adapters
python3 infra/fixtures.py
```

The bootstrap creates inactive slots for the four additional adapters. Run the Mumbai delivery workflow on main to start them with the first verified images. For subsequent releases, use **Run workflow** and choose one service for independent deployment or leave **all** selected to reconcile changes. Each deployment uploads a unique image tag to ECR and pins the task definition by digest. Tasks use public subnets and public IPs for outbound AWS API and image access. The broker accepts Kafka traffic on TCP 9098 from the Atlas client and WireGuard gateway security groups. The gateway uses a reserved Elastic IP and starts automatically. Use `infra/vpn.py` and `python3 -m kraft.teams` from the infrastructure directory to verify or reconcile the VPN and team topics. Follow the [private Kafka runbook](../docs/runbooks/private-kafka.md) to export private team bundles. The broker has a private IP and its subnet has no internet or NAT route.

Logs are under `/atlas/pilot/services`. Check `atlas-pilot-status-dead` for events that exceed the retry window. The observer runs as a single task so it can sequence observations by receipt order. EventBridge delivery can be delayed or reordered. The relay deduplicates event IDs and ignores later progress after a terminal event. The console reports technical status only. A lost submission receipt is ambiguous. Reconcile the native job using the attempt ID before a new submission. The pilot stores history and drafts in DynamoDB and uses one task per service. Capacity and recovery under production load require separate measurements.

From this directory test the service boundaries with `python3 -m unittest discover -s tests -v` after installing requirements.txt.

## Automated delivery

Every push to the connector main branch runs the [Mumbai workflow](https://github.com/Atlas-job-orchestration-engine/atlas-connector-aws/actions/workflows/delivery.yml). Pull requests run tests with read-only access. The deployment job obtains a temporary role with OIDC, checks main is current, builds changed ARM64 images, pins the ECR digests and rolls out each changed service. It verifies the exact task revisions after ECS stabilizes. A rollback or a missing task fails the workflow. Revert the offending connector commit on main to restore the previous image set. Use **Run workflow** on current main to reconcile after an interruption.

Java packaging and simulator conformance run separately from the Python services. A change to a Java worker alone does not change the running pilot. Infrastructure creation and IAM changes use operator scripts. The pipeline reconciles target bindings with the versioned deployment settings. Each adapter receives only its own binding.

### Web release and setup

The Mumbai pilot also supports a pay-per-request HTTPS endpoint on Lambda. It serves the console files and forwards authenticated API calls to the existing Mumbai API Gateway. With the regional web API and the pilot edge parameters already provisioned, run `AWS_PROFILE=atlas-demo python3 infra/host_web.py` from this directory. Rerun it after changing the console files. Sign in as `atlas` with the SecureString in `/atlas/pilot/edge/password`. A separate `/atlas/pilot/edge/browser-password` SecureString is accepted only from the comma-separated public IPs set in `ATLAS_BROWSER_IP` at deployment.

The console has a workspace, approved-target templates, and the complete [AWS onboarding guide](../docs/cross-account-onboarding.md). All three entry points package the same Markdown. It is rendered in the browser and can be downloaded as a file.

#### Add connector types to the console

The workspace, account filters and approved-target cards load dynamically from `/api/templates`. When a new AWS worker and its route are implemented, add its label, descriptions, sample target, IAM permissions, and event pattern in [connectors.js](console/public/connectors.js). Update the [onboarding guide](../docs/cross-account-onboarding.md) and run `python3 -m unittest discover -s tests -v`; the console asset test verifies that all sample policies and event patterns match the backend's target-binding contract. Redeploy the console and Lambda web endpoint after review.

### CloudFront setup

The job updates only changed static objects in the private S3 bucket. Until AWS verifies CloudFront access, use the SSM tunnel. An absent distribution produces a warning on the release. CloudFront setup can be retried after verification. From this directory with the pilot profile run:

```sh
python3 infra/bootstrap_ci.py
python3 infra/front.py
```

For a new pilot, run bootstrap_ci.py before deploying the console and run front.py after ECS service creation. The original operator identity needs the Atlas infrastructure permissions. The Actions role cannot administer IAM or create distributions. The web bootstrap uses the existing VPC, a dedicated security group, an HTTP API private integration and SRV service discovery. It configures CloudFront viewer authentication for both S3 and the API. Port 8081 checks a separate origin credential. The local SSM listener stays on loopback port 8080.

After CloudFront creation, run the delivery workflow and verify the displayed HTTPS URL prompts for authentication and loads the job list. Sign in as `atlas` with the SecureString at `/atlas/pilot/edge/password` from Systems Manager Parameter Store. Keep that password out of Git and build logs. This shared login is for the pilot only. The deployment invalidates changed assets on subsequent releases.
