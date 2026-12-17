# Atlas AWS connector pilot

The Mumbai pilot runs five independent ECS services in `atlas-aws-demo-jobs`. Each image contains the selected service and the shared Python wire and transport code. The adapters run independently of the console and connector. The existing Java simulator and native test commands have their own per-worker topics.

| Service | Reads | Sends |
| --- | --- | --- |
| `console` | Job registrations and `atlas.execution.observed.aws.v1` | `atlas.execution.command.aws.v1` |
| `connector` | Shared AWS commands and DynamoDB registrations | One keyed record to the selected internal topic, or a rejection observation |
| `batch` | `atlas.internal.aws.batch.v1` and the registered job | Batch SubmitJob and a submission observation |
| `ec2-ssm` | `atlas.internal.aws.ec2-ssm.v1` and the registered job | A fixed 15-second SSM command and a submission observation |
| `observer` | EventBridge events via SQS `atlas-pilot-status` and the saved native identity | Correlated execution observations to the shared topic |

The command and observation topics live on `atlas-pilot-kafka`. The two adapter topics live on `atlas-pilot-aws-internal`. Each pilot topic has three partitions, replication factor two and a `tenantId:jobRunId` key. The adapters load configuration and the expected task role ARN from `atlas-pilot-jobs`. The ECS credential provider supplies temporary credentials. Commands carry only the job reference, versions, parameters and execution identity.

## Test an execution

Use the AWS CLI and Session Manager plugin with the `atlas-demo` profile. From this directory, run `./tunnel` and open [the console](http://127.0.0.1:18765). The console listens on the task's loopback interface. The tunnel needs an active ECS Exec agent and permission to start an SSM port forwarding session. Restart the tunnel after a console deployment or session expiry.

Choose **Register jobs** to load either Mumbai template, upload a JSON file, or paste an array of up to 50 jobs. Keep the AWS binding from the selected template. A changed definition needs a new version. Select a saved job to review the generated request. **Produce command** sends that exact draft once. Expand terminal rows to read the full Kafka payloads. Choose a recent run to reconnect to its observations.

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

Replace JOB_ID with a returned registration ID. Each run creates a new attempt and triggers a real AWS operation. Use watch to resume an existing run. The pilot Batch definition runs a short sleep on Fargate. The EC2 test uses AWS-RunShellScript on the Mumbai demo instance. Sydney user credentials and arbitrary shell commands are excluded from the pilot registry.

## Operate the pilot

The environment-specific settings live in [pilot.py](infra/pilot.py). The deployment expects the Atlas VPC, client and broker security groups, main MSK cluster, demo EC2 instance and ECS cluster in the pilot account. Use Python 3.12+, boto3 from requirements.txt, and Docker with ARM64 build support. The following operations create billable resources. The internal cluster command checks for an existing cluster first.

```sh
python3 infra/pilot.py internal
python3 infra/pilot.py setup
python3 infra/pilot.py topics
python3 infra/bootstrap_ci.py
python3 infra/deploy.py console observer connector batch ec2-ssm
```

Pass one service name to deploy it on its own. Each deployment uploads a unique image tag to ECR and pins the task definition by digest. Tasks use public subnets and public IPs for outbound AWS API and image access. The task security group for MSK has no inbound rules. MSK stays private.

Logs are under `/atlas/pilot/services`. Check `atlas-pilot-status-dead` for events that exceed the retry window. The observer runs as a single task so it can sequence observations by receipt order. EventBridge delivery can be delayed or reordered. The relay deduplicates event IDs and ignores later progress after a terminal event. The console reports technical status only. A lost submission receipt is ambiguous. Reconcile the native job using the attempt ID before a new submission. The pilot stores history and drafts in DynamoDB and uses one task per service. Capacity and recovery under production load require separate measurements.

From this directory test the service boundaries with `python3 -m unittest discover -s tests -v` after installing requirements.txt.

## Automated delivery

Every push to the connector main branch runs the [Mumbai workflow](https://github.com/Atlas-job-orchestration-engine/atlas-connector-aws/actions/workflows/delivery.yml). Pull requests run tests with read-only access. The deployment job obtains a temporary role with OIDC, checks main is current, builds changed ARM64 images, pins the ECR digests and rolls out each changed service. It verifies the exact task revisions after ECS stabilizes. A rollback or a missing task fails the workflow. Revert the offending connector commit on main to restore the previous image set. Use **Run workflow** on current main to reconcile after an interruption.

Java packaging and simulator conformance run separately from the Python services. A change to a Java worker alone does not change the running pilot. Infrastructure creation, IAM and target binding changes use the operator scripts and are excluded from routine delivery.

### Web release and setup

The job updates only changed static objects in the private S3 bucket. Until AWS verifies CloudFront access, use the SSM tunnel. An absent distribution produces a warning on the release. CloudFront setup can be retried after verification. From this directory with the pilot profile run:

```sh
python3 infra/bootstrap_ci.py
python3 infra/front.py
```

For a new pilot, run bootstrap_ci.py before deploying the console and run front.py after ECS service creation. The original operator identity needs the Atlas infrastructure permissions. The Actions role cannot administer IAM or create distributions. The web bootstrap uses the existing VPC, a dedicated security group, an HTTP API private integration and SRV service discovery. It configures CloudFront viewer authentication for both S3 and the API. Port 8081 checks a separate origin credential. The local SSM listener stays on loopback port 8080.

After CloudFront creation, run the delivery workflow and verify the displayed HTTPS URL prompts for authentication and loads the job list. Sign in as `atlas` with the SecureString at `/atlas/pilot/edge/password` from Systems Manager Parameter Store. Keep that password out of Git and build logs. This shared login is for the pilot only. The deployment invalidates changed assets on subsequent releases.
