# Live Fargate example

This standalone Java runner exercises EcsAdapter.submit and observe using the named CLI profile directly.
It enables a public IP for the sandbox image pull. Use an approved public subnet, a security group
with no inbound rules and scoped credentials. The deployed worker uses private networking and shared STS.
This example bypasses Kafka, the ledger and the coordinator. Each real run can incur charges.

Register the sample task definition with your sandbox execution role and existing CloudWatch log group.
Use a private local directory for target.json and request.json. Copy one target object from
fixtures/registry.v1.json and supply the approved cluster, pinned definition ARN, region, roles,
subnet and security group. Set requiredContainers to ["main"] and omit eventQueueArn.
Copy fixtures/request.v1.json and match the target binding. Supply fresh run, attempt, event and
idempotency identifiers and a short submission deadline. Keep the original identifiers for recovery.
If a result is uncertain, check ECS by startedBy using the printed token before any new run.

Build from the repository root in PowerShell with Java 21, Maven 3.9+ and AWS CLI v2.

```powershell
mvn -B -ntp -pl :atlas-aws-ecs -am verify
$worker = (Resolve-Path connectors/aws/workers/ecs).Path
Set-Location <private-demo-directory>
jar xf "$worker/target/atlas-aws-ecs-0.1.0-SNAPSHOT.jar" BOOT-INF/lib BOOT-INF/classes
javac -proc:none -cp "BOOT-INF/classes;BOOT-INF/lib/*" -d . "$worker/examples/fargate/Demo.java"
# The following command submits one real task
java -cp ".;BOOT-INF/classes;BOOT-INF/lib/*" io.atlas.aws.ecs.Demo --run-public-demo <approved-profile>
```

Expect eight progress messages over two minutes in CloudWatch and a STOPPED observation
with exit0=0 and SUCCEEDED. A polling timeout leaves the task outcome unknown.

## Event-driven walkthrough

Start with the question “How can Atlas tell whether a container job actually finished?”
Follow a single attempt across these views.

1. **Job definition.** Open task-definition.json. A task definition is a versioned recipe.
   Fargate runs one copy of the container. This example prints eight progress messages 15 seconds
   apart to simulate batch work. CloudWatch shows application output.
2. **Submission.** Show EcsTarget.parse and EcsAdapter.submit. The worker checks the approved
   cluster, revision, network and required containers. It records a submission intent before
   RunTask. The returned task ARN identifies this execution. SUBMITTED means AWS acknowledged it.
3. **Live execution.** In ECS open the cluster's Tasks tab, select the ARN and show the
   container's status and Logs tab. During the two-minute job, open the EventBridge rule and
   show its cluster and revision filters, SNS target and raw SQS subscription.
4. **Return path.** Show EcsAdapter.decode and map. The worker correlates startedBy, group
   and scoped identity to the ledger. PostgreSQL stores evidence and the outbox before Kafka
   delivery. A drained queue can be empty. Show the native event inbox and Kafka records instead.
5. **Result.** Select Stopped tasks and show the main container exit code. Compare it to
   evidence.facts.exit0 and verify the same nativeExecutionId in Kafka. RUNNING and SUCCEEDED
   with evidence.source ECS_EVENT prove push delivery. ECS_DESCRIBE_TASKS indicates polling.
   Atlas core owns business exit criteria and workflow release.

### Running the event example in an approved sandbox

EventRun.java is a separate entry point for an isolated Kafka broker, empty worker database
and dedicated queue. It uses the shared WorkerRuntime, ledger, native event ingress and Kafka
outbox. The example enables a public IP, signs SQS requests with the local CLI profile and
limits submission to one configured group per process. Production uses the shared STS provider
and SqsEventPoller. The demo does not exercise central coordinator admission.

Use the same extracted jar and private directory described above. Follow the ECS README to
deploy events.yaml. Register exactly one target in event-registry.json using the structure in
fixtures/registry.v1.json and the stack's EventQueueArn. Match the immutable version in the
request. Set ATLAS_KAFKA_BOOTSTRAP_SERVERS, ATLAS_KAFKA_GROUP_ID (ending in
atlas-worker-aws-ecs-v1), SPRING_DATASOURCE_URL, SPRING_DATASOURCE_USERNAME and
SPRING_DATASOURCE_PASSWORD locally. Use a dedicated, least-privileged sandbox profile.

```powershell
javac -proc:none -cp "BOOT-INF/classes;BOOT-INF/lib/*" -d . "$worker/examples/fargate/EventRun.java"
$request = Get-Content -Raw request.json | ConvertFrom-Json
$env:ATLAS_DEMO_GROUP = "$($request.jobRunId):$($request.attemptId)"
$env:ATLAS_DEMO_PROFILE = $profile
$env:ATLAS_RUN_PUBLIC_DEMO = 'YES'
java "-Duser.timezone=UTC" -cp ".;BOOT-INF/classes;BOOT-INF/lib/*" io.atlas.aws.ecs.EventRun --spring.profiles.active=native --atlas.native.registry-file=event-registry.json --spring.main.web-application-type=none
```

Once the partition is assigned, publish the approved request once to
atlas.execution.command.aws.ecs.v1 using tenantId:jobRunId as the key. This starts a billable task.
Read atlas.execution.observed.aws.ecs.v1 from a separate consumer group. The demo listens
for up to 500 seconds. If it exits early, check the original task and queue before any new attempt.
Save sanitized evidence and drain the queue before removing the demo infrastructure.
