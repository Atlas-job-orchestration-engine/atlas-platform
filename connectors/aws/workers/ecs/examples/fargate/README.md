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
