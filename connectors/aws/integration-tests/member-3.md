# Member 3 · AWS worker handoff

The Batch and EC2 SSM changes are independent of each other. The isolation test exercises the existing simulator topology. All three branches use the shared code available on local main at 6cc53f5. Confirm the shared runtime version with Member 1 before final integration.

| Package | Review branch | Scope and result |
| --- | --- | --- |
| AWS-09 | feat/aws-09-batch-adapter | [Batch](../workers/batch/README.md) and [native checks](../workers/batch/evidence.md). EC2 only, revision 1, polling. |
| AWS-10 | feat/aws-10-ec2-ssm-adapter | [SSM](../workers/ec2-ssm/README.md) and [native checks](../workers/ec2-ssm/evidence.md). One node, fixed document version and smoke template. |
| AWS-14 | Each worker branch | Live technical outcomes, allowed and denied status reads, simulated submit permissions and injected response loss. Production role tests remain open. |
| AWS-15 | feat/aws-15-worker-isolation | Real local Kafka, PostgreSQL and simulator workers. Native Glue validation awaits Member 2. Atlas and Snowflake need the coordinator, a target and agreed evidence rules. |
| AWS-16 | Each worker branch | Buildable local images, operating instructions and sample execution durations. Production throughput, quotas, alert thresholds, drain exercise and signed release digests remain open. |

## Local results on 2026-12-15

The Java 21 reactor passed all 16 modules with `mvn -B -ntp clean verify`. The opt-in tests below ran separately. Both worker fixture sets passed JSON Schema checks. Each adapter passed six offline tests plus a Kafka/PostgreSQL native-profile test with a fake provider. The worker-specific live suites exercised real AWS separately from Kafka.

The baseline WorkerSmokeTest passed. GlueBatchIsolationTest completed in 32.23 seconds in UTC. It paused Glue before sending requests, verified Batch completion during the pause, resumed and restarted Glue, replayed both requests and checked distinct routing and database permissions. During a six-request Batch burst, Kafka was paused until a terminal outbox entry was pending. After resume, the recorded event ID arrived unchanged. Each tracked attempt produced one ordered sequence with a stable identity. This is a recovery sample, not a throughput benchmark.

## Reproduce locally

Use the combined checkout for all gates. Run only on a dedicated Docker Desktop project with free local ports 39092, 45432, 38081 and 38082. The drill controls only project `atlas-member3`. The following commands run from the repository root in PowerShell. The temporary database commands are for a fresh Compose volume. The existing Compose file does not create an SSM database.

```powershell
$compose = @('compose','-p','atlas-member3','-f','connectors/aws/compose/compose.yaml')
docker @compose up -d --wait kafka postgres
docker @compose run --rm --no-deps --entrypoint /bin/bash topics -c 'sed s/\\r$// /atlas/init-topics.sh | bash'
docker @compose exec -T postgres psql -U atlas_local_admin -d postgres -v ON_ERROR_STOP=1 -c "CREATE USER atlas_ec2_ssm WITH PASSWORD 'local_ec2_ssm'" -c 'CREATE DATABASE atlas_ec2_ssm OWNER atlas_ec2_ssm' -c 'REVOKE CONNECT ON DATABASE atlas_ec2_ssm FROM PUBLIC'
docker @compose build glue batch
docker @compose up -d --no-deps --no-build glue batch
mvn -B -ntp -pl :atlas-aws-integration-tests -am '-Datlas.smoke=true' test
mvn -B -ntp -pl :atlas-aws-integration-tests -am '-Datlas.member3.isolation=true' '-Duser.timezone=UTC' test
mvn -B -ntp -pl :atlas-aws-batch,:atlas-aws-ec2-ssm -am '-Datlas.member3.runtime=true' '-Duser.timezone=UTC' verify
docker @compose down
```

The topic initialization step normalizes Windows line endings inside the container. UTC avoids a PostgreSQL driver failure on the Asia/Calcutta alias. The native-profile checks use a separate test schema, dedicated groups and the synthetic target registry. They inject fake SDK clients and require no AWS keys. Use the worker READMEs for separately authorized cloud checks. If interrupted, unpause Kafka and Glue before rerunning. Preserve the database volume if needed for investigation.

## Remaining integration decisions

* Member 1 and core should confirm the runtime revision, QUEUED and control acknowledgement representation, observation provenance and coordinator release checks. A missing receipt stays UNKNOWN even when a test-only observer can see completion.
* Bind one approved assume-role target per worker and verify the deployment trust and denied write cases with those roles. The EC2 instance profile used by Batch is separate from the worker role.
* Repeat the isolation test with Member 2's approved native Glue path. Run the mixed dependency chain only after the Snowflake target and evidence contract are ready. Production admission remains disabled for both workers.
