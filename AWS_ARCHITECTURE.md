# Atlas AWS Connector Architecture

## 1. Overview

Atlas is a resilient workflow orchestration platform. The execution coordinator selects an authorized worker for each job attempt and determines the logical outcome from execution evidence before advancing the workflow DAG. The AWS connector translates pinned Atlas execution requests into native AWS operations and returns correlated observations.

This document describes the Mumbai pilot architecture, its AWS resources, network and security boundaries, six execution adapters, cross-account onboarding, messaging, persistence, observability, release process and the native-worker reference architecture. It is based on the repository's current working-tree configuration and implementation. AWS resource availability, running task revisions and account restrictions have not been independently checked against the live account.

| Environment property | Configuration |
| --- | --- |
| Atlas AWS account | `117889972903` |
| Primary region | `ap-south-1` (Mumbai) |
| Environment | `pilot` |
| Resource prefix | `atlas-pilot` |
| Execution platform | Amazon ECS on AWS Fargate, Python services |
| Messaging | Private Apache Kafka on Amazon EC2 |
| Persistent registry and execution evidence | Amazon DynamoDB |
| Native AWS event intake | Amazon EventBridge and Amazon SQS |
| Container registry | Amazon ECR |
| Delivery | GitHub Actions with AWS IAM OIDC federation |
| Web access | AWS Lambda Function URL, optional CloudFront, and SSM tunnel |

## 2. End-to-end architecture

```mermaid
flowchart TB
    USER[Operator / browser]
    CLI[Atlas CLI / local browser]
    COORD[Atlas execution coordinator / approved Kafka client]
    subgraph ATLAS[Atlas AWS account - Mumbai]
        WEB[Lambda Function URL<br/>atlas-pilot-web] -->|Authenticated API proxy| API[API Gateway HTTP API]
        CF[CloudFront + viewer authentication] -->|Static files| S3[Private S3 bucket]
        CF -->|API requests| API
        API --> VLINK[VPC Link + AWS Cloud Map]
        subgraph VPC[Atlas VPC]
            VLINK -->|TCP 8081| CONSOLE[ECS console]
            subgraph KAFKA[Private EC2 Apache Kafka broker]
                COMMAND[Shared AWS command topic]
                WORK[Six internal adapter topics]
                OBSERVED[Shared AWS observation topic]
            end
            CONSOLE --> COMMAND
            OBSERVED --> CONSOLE
            COMMAND --> ROUTER[ECS connector / router]
            ROUTER --> WORK
            WORK --> ADAPTERS[Six independent ECS adapters]
            ROUTER -->|Rejected request| OBSERVED
            ADAPTERS -->|Submission and synchronous evidence| OBSERVED
            OBSERVER[ECS observer]
            OBSERVER --> OBSERVED
        end
        CONSOLE <--> DDB[(DynamoDB atlas-pilot-jobs)]
        ROUTER <--> DDB
        ADAPTERS <--> DDB
        OBSERVER <--> DDB
        ADAPTERS -->|Native AWS APIs| LOCAL[Local AWS workloads]
        LOCAL --> DEFAULT[Default EventBridge bus]
        DEFAULT --> Q[SQS atlas-pilot-status]
        Q --> OBSERVER
        CROSS[Custom EventBridge bus<br/>atlas-pilot-cross-account] --> Q
        Q -.->|Redrive| DLQ[SQS dead-letter queue]
        IAM[IAM / STS / Parameter Store] -.-> ADAPTERS
        IAM -.-> WEB
    end
    subgraph REMOTE[Approved target AWS account and region]
        ROLE[Workload-specific IAM role] --> TARGET[Batch / EC2 SSM / Lambda / Glue / ECS]
        TARGET --> EVENT[Default EventBridge bus]
        EVENT --> FORWARD[AtlasEventForwarderRole]
    end
    USER -->|HTTPS| WEB
    USER -.->|Optional HTTPS| CF
    CLI -->|ECS Exec and SSM port forwarding| CONSOLE
    COORD --> COMMAND
    OBSERVED --> COORD
    ADAPTERS -->|STS AssumeRole and regional AWS APIs| ROLE
    FORWARD -->|events:PutEvents| CROSS
```

The workload nodes represent the AWS services that execute jobs. Their compute placement follows each registered target's configuration. EventBridge receives the asynchronous completion signals. Lambda Sync returns evidence directly to its adapter.

## 3. AWS infrastructure inventory and network

| AWS resource | Name or identifier | Function |
| --- | --- | --- |
| VPC | `vpc-0fda4f7ffdb5253cd` | Existing Atlas network |
| ECS cluster | `atlas-aws-demo-jobs` | Hosts the nine independent connector services and the Mumbai ECS job fixture |
| ECS service subnets | `subnet-071aa4bc2ebb3de6c`, `subnet-0ebc6471ca6a10025` | Public subnets for Fargate services with outbound AWS API and image access |
| Client security group | `sg-092a987fa5a47c189` | ECS connectivity to private Kafka |
| Broker subnet | `subnet-0fb21f7781fd127a2` | Private subnet without internet or NAT route |
| Broker EC2 instance | `i-0f78234c4f7c6a6ac` | Private Kafka broker and KRaft controller |
| Broker endpoint | `172.31.65.223:9098` | TLS/SCRAM Kafka traffic |
| Broker management group / fixture SG | `sg-0b99c985d1e0a6cb0` | Authorized SSH hop to broker and local job fixture networking |
| Local SSM workload and VPN gateway instance | `i-095c14a135a85fa94` | Managed EC2 target and persistent WireGuard gateway |
| WireGuard gateway | `13.235.118.34:51820` (UDP), `eipalloc-0f004e0e8242e5aba` | Stable authenticated VPN endpoint for connector teams |
| WireGuard security group | `sg-00fd9b2a51fbae1b9` | VPN ingress and scoped broker connectivity |
| DynamoDB table | `atlas-pilot-jobs` | Job registry, approved targets, traces, attempt ledger and native events |
| EventBridge rules | `atlas-pilot-<mode>-status` | Filter native local execution events |
| EventBridge custom bus | `atlas-pilot-cross-account` | Receive approved remote execution events |
| SQS source queue | `atlas-pilot-status` | Buffer native status messages for observer |
| SQS DLQ | `atlas-pilot-status-dead` | Messages exceeding the configured receive limit |
| ECR repositories | `atlas-pilot/<service>` | Nine immutable container image repositories |
| CloudWatch Logs | `/atlas/pilot/services` | ECS service and selected fixture logs, 14-day retention |
| API Gateway HTTP API | `atlas-pilot-web` | Routes `/api/*` to the private ECS integration |
| VPC Link | `atlas-pilot-web` | API Gateway access to the console's private listener |
| AWS Cloud Map | `console.pilot.atlas.internal` | SRV service discovery on port 8081 |
| Lambda web function | `atlas-pilot-web` | Authenticated browser entry and API proxy |
| CloudFront/S3 web path | `atlas-pilot-web-117889972903` (S3 bucket) | Optional HTTPS static console delivery using Origin Access Control |
| S3 Glue fixtures | `atlas-pilot-fixtures-117889972903` | Glue test script at `glue/test.py`, when Glue setup is authorized |
| S3 Kafka archive | `atlas-pilot-kafka-archive-117889972903` | Encrypted pre-cutover MSK records and offsets |
| Systems Manager Parameter Store | `/atlas/pilot/` | Kafka connection/credentials, edge credentials and target external IDs |

### Network flows

| Source | Destination | Transport / access |
| --- | --- | --- |
| ECS services / approved routed clients | Kafka EC2 | TCP 9098, SASL_SSL, SCRAM-SHA-512 and topic/group ACLs |
| Management host | Kafka EC2 | TCP 22 through the approved management SG and SSM forwarding path |
| Connector team laptops | WireGuard gateway | UDP 51820 using individual team keys |
| WireGuard gateway | Kafka EC2 | TCP 9098 with restricted forwarding and SNAT |
| Browser | Lambda Function URL or configured CloudFront | HTTPS 443, application/edge authentication |
| Lambda or CloudFront | API Gateway | HTTPS 443 with the `X-Atlas-Origin` bridge credential |
| API Gateway VPC Link SG | ECS console API SG | TCP 8081, private integration discovered through Cloud Map |
| Local developer using the tunnel | ECS console | `127.0.0.1:18765` forwarded to task loopback `127.0.0.1:8080` |
| ECS tasks | ECR, Logs, DynamoDB, SSM, STS, SQS and workload APIs | Outbound regional HTTPS as required by service role |

The pilot ECS tasks use `awsvpc` networking and assigned public IPs for outbound connectivity. Kafka has no public IP and its ingress is scoped by security group. Team laptops reach Kafka using the WireGuard VPN with individual team profiles and Kafka credentials. Other external VPC clients require approved private routing and credentials.

**Sources**  
[Pilot resource configuration](connectors/aws/services/infra/pilot.py), [ECS deployment](connectors/aws/services/infra/deploy.py), [Broker provisioning](connectors/aws/services/infra/broker.py), [Web networking](connectors/aws/services/infra/front.py), [Private Kafka runbook](connectors/aws/docs/runbooks/private-kafka.md).

## 4. ECS microservices

Every pilot service has an independent Fargate task definition, ECR repository, Kafka identity and IAM task role. The standard deployment uses one Linux ARM64 task per service with 0.25 vCPU and 512 MiB memory. ECS deployment circuit breakers enable rollback. The observer uses a stop-before-start deployment configuration to maintain a single observation sequencer.

| ECS service (`atlas-pilot-` prefix) | Reads | Responsibility / output |
| --- | --- | --- |
| `console` | DynamoDB jobs and shared observations | Register job definitions, preview and produce commands, display run history and Kafka observations |
| `connector` | Shared AWS commands, DynamoDB | Validate request, route and deadline, then publish to a worker topic or emit rejection evidence |
| `batch` | Batch internal topic, DynamoDB | Submit AWS Batch jobs |
| `ec2-ssm` | EC2/SSM internal topic, DynamoDB | Send an approved Systems Manager Run Command |
| `lambda-sync` | Lambda Sync internal topic, DynamoDB | Invoke Lambda synchronously and publish acknowledgment and terminal response evidence |
| `lambda-async` | Lambda Async internal topic, DynamoDB | Invoke Lambda asynchronously and publish acknowledgment |
| `glue` | Glue internal topic, DynamoDB | Start an AWS Glue job run |
| `ecs` | ECS internal topic, DynamoDB | Launch a one-off ECS task |
| `observer` | SQS status queue, DynamoDB native correlation | Validate, correlate and normalize AWS execution events and publish observations |

The task execution role `atlas-pilot-execution` pulls images, writes task logs and retrieves the configured Kafka secrets. Application task roles are service specific. The console alone enables ECS Exec for the operator tunnel.

## 5. Kafka messaging

The broker is Apache Kafka 3.9.2 on an ARM64 `t4g.micro` EC2 instance with Standard CPU credits, 256–384 MiB JVM heap and an encrypted 8 GiB gp3 root volume retained on termination. It runs under systemd (`atlas-kafka`) as a combined KRaft broker/controller.

All eight AWS topics have three partitions and one replica. Retention is 72 hours or 64 MiB per partition, with 16 MiB log segments. Automatic topic creation is disabled. The AWS pilot uses a common message key `tenantId:jobRunId` and UTF-8 JSON schema version 1.

| Topic | Producer | Consumer |
| --- | --- | --- |
| `atlas.execution.command.aws.v1` | Atlas coordinator / console / authorized publisher | Connector |
| `atlas.internal.aws.batch.v1` | Connector | Batch worker |
| `atlas.internal.aws.ec2-ssm.v1` | Connector | EC2/SSM worker |
| `atlas.internal.aws.lambda-sync.v1` | Connector | Lambda Sync worker |
| `atlas.internal.aws.lambda-async.v1` | Connector | Lambda Async worker |
| `atlas.internal.aws.glue.v1` | Connector | Glue worker |
| `atlas.internal.aws.ecs.v1` | Connector | ECS worker |
| `atlas.execution.observed.aws.v1` | Connector, six adapters and observer | Atlas coordinator / console / authorized readers |

Consumer groups follow `atlas-pilot-<service>`. ACLs restrict a service to its own topic operations and group. Producers use acknowledgments from all in-sync replicas and Kafka idempotence. Consumers disable auto-commit and commit after handling a record. Broker TLS validates the Atlas CA and advertised broker identity.

The `EXTERNAL` and `INTERNAL` connection settings resolve to the same private broker. The repository includes the retired two-cluster MSK configuration (`atlas-pilot-kafka` and `atlas-pilot-aws-internal`) and migration tooling. Historical messages and offsets are archived in S3. The private Kafka runbook documents the EC2 broker as the pilot configuration.

### Shared broker access for other connector teams

| Team | Command or request topic | Observation topic |
| --- | --- | --- |
| Snowflake | `atlas.execution.requested.snowflake.v1` | `atlas.execution.observed.snowflake.v1` |
| Mainframe | `atlas.execution.requested.mainframe.v1` | `atlas.execution.observed.mainframe.v1` |
| HTTP | `atlas.execution.requested.http.v1` | `atlas.execution.observed.http.v1` |
| OpenShift | `atlas.execution.command.openshift.team.v1` | `atlas.execution.observed.openshift.team.v1` |

All sixteen topics (eight AWS and eight team topics) are hosted by this broker. Team clients receive their own WireGuard profile, SCRAM principal (`atlas-team-<team>`), group prefix, ACLs and broker CA. The VPN firewall routes only Kafka TCP 9098. Kafka and WireGuard start automatically under systemd; the reserved gateway Elastic IP persists across stop/start cycles. Profiles and passwords are stored as SecureStrings under `/atlas/pilot/kafka/teams/<team>/wireguard` and `/atlas/pilot/kafka/teams/<team>/password`. Operators can reconcile the gateway and team ACLs or export a private connection bundle using the [private Kafka runbook](connectors/aws/docs/runbooks/private-kafka.md). Shared topics have topic-level access controls. Tenant-level authorization requires an additional gateway or isolated topics.

**Sources**  
[Private Kafka runbook](connectors/aws/docs/runbooks/private-kafka.md), [Shared Kafka access](connectors/aws/docs/shared-kafka-access.md), [Team Kafka](connectors/aws/docs/team-kafka.md), [Topic ACL provisioning](connectors/aws/services/infra/kraft/topics.py).

## 6. Job types and native execution

| Job type | Worker route | AWS API | Native correlation and terminal evidence |
| --- | --- | --- | --- |
| `AWS_BATCH_JOB` | `aws-batch` | `batch:SubmitJob` | Batch job ID, Batch Job State Change. Validate the registered queue and definition revision. Remote targets also verify the configured compute environment. |
| `EC2_SSM_COMMAND` | `aws-ec2-ssm` | `ssm:SendCommand` | SSM command ID, EC2 Command Invocation Status-change Notification for the pinned instance and document. |
| `LAMBDA_SYNC` | `aws-lambda-sync` | `lambda:InvokeFunction` with `RequestResponse` | Lambda request ID, HTTP status, function error and optional configured attempt/request ID echo validation. |
| `LAMBDA_ASYNC` | `aws-lambda-async` | `lambda:InvokeFunction` with `Event` | HTTP 202 acknowledgment, attempt ID in request payload for correlation, then Lambda success/failure destination event. |
| `GLUE_ETL_JOB` | `aws-glue` | `glue:StartJobRun` | Glue job run ID and Glue Job State Change for the registered job. |
| `ECS_RUN_TASK` | `aws-ecs` | `ecs:RunTask` | ECS task ARN; attempt ID as `startedBy` and `clientToken`; task state events verified against cluster, task-definition revision and required containers. |

For ECS, a stopped task succeeds only when the required containers exit with code zero under `EssentialContainerExited`. A user-initiated stop maps to `CANCELLED`. Other stopped conditions map to `FAILED`.

### Built-in Mumbai job fixtures

| Workload | Target configuration |
| --- | --- |
| AWS Batch | Fargate compute environment `atlas-pilot` with maximum 4 vCPUs, queue `atlas-pilot`, pinned job definition `atlas-pilot:1`, BusyBox `sleep 15` |
| EC2/SSM | Registered demo instance, `AWS-RunShellScript`, document version `1`, fixed 15-second sleep with a 60-second execution timeout |
| Lambda Sync | `atlas-pilot-test-lambda-sync`, ARM64 Python 3.12 echo fixture |
| Lambda Async | `atlas-pilot-test-lambda-async`, ARM64 Python 3.12 fixture; both destinations use the default EventBridge bus, maximum retry attempts 0, event age 120 seconds |
| Glue | `atlas-pilot-test-glue`, Python shell script in the private fixture S3 bucket |
| ECS | `atlas-pilot-test-ecs:1`, one Fargate task with essential `probe` container that sleeps for 12 seconds |

The runbook documents an organization-level restriction on Glue in the pilot account. The service supports Glue, but successful native execution depends on authorization in the registered target account. Local fixtures and real AWS smoke executions may incur charges.

**Sources**  
[Workload fixtures](connectors/aws/services/infra/fixtures.py), [Adapter configuration](connectors/aws/services/infra/deploy.py), [Observer mappings](connectors/aws/services/observer/main.py), [Pilot operator guide](connectors/aws/services/README.md).

## 7. Registry, commands and execution state

DynamoDB `atlas-pilot-jobs` uses on-demand billing (`PAY_PER_REQUEST`), string partition and sort keys (`pk`, `sk`), and JSON bodies. Runtime writes use conditional creation, and reads use strong consistency. Jobs are versioned and immutable. The registration ID is derived from tenant, application, node, job type, target reference, target version and job-definition version.

| Partition key | Sort key pattern | Stored data |
| --- | --- | --- |
| `JOB` | Job registration hash | Immutable definition, registered AWS binding, parameter and policy references |
| `TARGET` | `<targetRef>#<targetVersion>` | Approved external target and account/region/role binding |
| `TARGET_CONFIG` | `<targetRef>#<targetVersion>` | Approval reservation before IAM and event provisioning |
| `DRAFT#<jobRunId>` | `COMMAND` | Exact generated execution request awaiting production |
| `RUN#<jobRunId>` | `COMMAND`, `TRACE#…`, `TRACE#OBS#<eventId>` | Run request, service progress and received execution evidence |
| `HISTORY` | Timestamp/run ID | Console run summaries |
| `ATTEMPT#<attemptId>` | `CLAIM`, `RESULT`, `PUBLISHED`, `PUBLISHED#TERMINAL` | Submission and publication state for deduplication and replay |
| `NATIVE#<nativeIdentity>` | `REQUEST`, `EVENT#<eventId>`, `SENT#<eventId>` | Local workload receipt, observations and delivery markers |
| `NATIVE#<account>#<region>#<mode>#<nativeIdentity>` | Same keys plus `BINDING` | Remote identity and approved binding, scoped by account and region |

### Command and observation contracts

`EXECUTION_REQUESTED` includes the tenant/application/node, `workflowRunId`, `jobRunId`, `attemptId`, attempt number, event and correlation IDs, job/target versions, priority, parameters, submission deadline, `connectorType=AWS` and the pinned `{workerId, routeVersion}`. The pilot uses `routeVersion=1`, attempt number 1 and the idempotency key `tenantId:jobRunId:1`. Current pilot job parameters are an empty object. Workload configuration comes from the approved binding.

`EXECUTION_OBSERVED` preserves the execution and routing identity, adds causation ID, deterministic event ID, observation sequence, timestamps, observation kind, normalized execution status, native execution ID, native status and evidence source/reference. For ECS terminal evidence, required container exit codes are included.

| Observation status | Meaning |
| --- | --- |
| `SUBMITTED` | AWS acknowledged submission |
| `QUEUED`, `RUNNING` | Native progress |
| `SUCCEEDED`, `FAILED`, `CANCELLED`, `TIMED_OUT` | Technical terminal outcome |
| `UNKNOWN` | Submission or receipt is ambiguous and requires reconciliation |

The console displays technical evidence. The Atlas execution coordinator is responsible for applying workflow exit criteria and deciding DAG advancement.

### Execution sequence

```mermaid
sequenceDiagram
    participant A as Atlas / console
    participant K as Kafka
    participant C as Connector
    participant D as DynamoDB
    participant W as Selected adapter
    participant N as Native AWS workload
    participant E as EventBridge / SQS
    participant O as Observer
    A->>K: EXECUTION_REQUESTED
    K->>C: Shared AWS command
    C->>D: Read immutable job and validate target
    alt Invalid registered job or expired request
        C->>K: FAILED / submission rejected
    else Valid request
        C->>K: Same command on selected internal topic
        K->>W: Route to worker
        W->>D: Conditional attempt claim and load binding
        W->>N: Submit with task role or assumed target role
        N-->>W: Native receipt or sync response
        W->>D: Persist result
        W->>K: SUBMITTED / rejected / uncertain
        alt Lambda Sync
            W->>K: Terminal response evidence
        else Asynchronous execution
            W->>D: Save native identity and request correlation
            N-->>E: Native progress / completion
            E-->>O: Receive queued event
            O->>D: Verify native identity and deduplicate
            O->>K: EXECUTION_OBSERVED
            O->>E: Delete SQS message after processing
        end
    end
    K-->>A: Correlated execution evidence
```

If an event arrives before the adapter saves the native correlation, the observer defers processing for an SQS retry. An attempt claim with no persisted result produces `UNKNOWN` on replay to avoid an automatic duplicate submission. Kafka records can still be redelivered, and downstream consumers should deduplicate by event ID.

**Sources**  
[Wire contracts](connectors/aws/services/shared/contracts.py), [Runtime and DynamoDB](connectors/aws/services/shared/runtime.py), [Dispatch](connectors/aws/services/shared/dispatch.py), [Console API](connectors/aws/services/console/main.py).

## 8. Cross-account and cross-region execution

Atlas keeps connector services in Mumbai and invokes the workload in its approved AWS account and region.

```mermaid
flowchart LR
    subgraph HOST[Atlas account - ap-south-1]
        REG[(Approved target registry)] --> WORKER[ECS adapter task role]
        PARAM[SSM external ID SecureString] --> WORKER
        WORKER --> STS[AWS STS AssumeRole]
        BUS[Custom EventBridge receiver bus] --> RULE[Target-specific receiver rule]
        RULE --> Q[SQS status queue]
        Q --> OBS[ECS observer]
        OBS --> K[Kafka observations]
    end
    subgraph TARGET[Workload account - registered region]
        ROLE[Target IAM role] --> AWS[Native AWS workload API]
        AWS --> EB[Default EventBridge bus]
        EB --> FWD[Target forwarding rule + AtlasEventForwarderRole]
    end
    STS -->|Temporary 15-minute credentials| ROLE
    FWD -->|events:PutEvents| BUS
```

### Approval workflow

1. The workload team supplies a handoff describing the environment, owner, tenant/application/node, job type, exact resource ARNs, account, region, role, target versions, completion evidence and smoke test.
2. The Atlas operator runs `infra/register_target.py` in the pilot account. It reserves the immutable binding, stores its external ID in Parameter Store, authorizes the assigned worker to assume the exact target role, configures any required receiver rules and publishes the approved `TARGET` registration.
3. The target administrator runs `infra/configure_target_account.py` in the workload account. It updates the workload IAM role trust and native resource permissions. For asynchronous events, it creates the restricted EventBridge forwarding rule and role. Lambda Async additionally requires configured success/failure destinations and destination publishing permission.
4. The console loads the approved account/region/target template. A job registration must match the approved tenant, application, resource and target version. Changes to the binding require a new target version and approval.
5. At dispatch, the adapter verifies its own role identity with STS, reads the approved external ID, assumes the workload role for 900 seconds with a workload-scoped session policy, and creates a regional AWS SDK client using temporary credentials.
6. The observer validates remote account, region, approved workload fields and native execution identity against the stored receipt before publishing observations.

### Trust and event routing

| Boundary | Authorization |
| --- | --- |
| Atlas worker to target role | Specific source role `arn:aws:iam::117889972903:role/atlas-pilot-<mode>` trusted by target IAM, with `sts:ExternalId` condition |
| Atlas task role policy | `sts:AssumeRole` for the approved target role and external ID, and `ssm:GetParameter` for its external ID reference |
| Target session | Short-lived STS credentials further restricted to the approved native actions, resources and region |
| Target EventBridge | `AtlasEventForwarderRole` trusts `events.amazonaws.com` for the specific rule and can put events to the Atlas receiving bus |
| Atlas receiving bus | `arn:aws:events:ap-south-1:117889972903:event-bus/atlas-pilot-cross-account` accepts the approved account's forwarding role |
| Receiver rule to SQS | Queue policy permits `events.amazonaws.com` for the exact rule ARN |

The target roles grant only the required service operations, including Batch submission and approved queue/compute-environment reads, SSM command submission against the instance/document, Lambda invocation, Glue job start, and ECS RunTask with pinned cluster and task definition. ECS `iam:PassRole` is limited to approved task/execution roles and the `ecs-tasks.amazonaws.com` service.

**Sources**  
[Cross-account onboarding](connectors/aws/docs/cross-account-onboarding.md), [Atlas target registration](connectors/aws/services/infra/register_target.py), [Target account configuration](connectors/aws/services/infra/configure_target_account.py), [Target permissions and event filters](connectors/aws/services/shared/target_policy.py).

## 9. EventBridge, SQS and observation delivery

| Adapter | Source | Event detail type |
| --- | --- | --- |
| Batch | `aws.batch` | `Batch Job State Change` |
| EC2/SSM | `aws.ssm` | `EC2 Command Invocation Status-change Notification` |
| Lambda Async | `lambda` | `Lambda Function Invocation Result - Success` / `Failure` |
| Glue | `aws.glue` | `Glue Job State Change` |
| ECS | `aws.ecs` | `ECS Task State Change` |

The default Mumbai account bus contains local fixture-specific rules. The custom cross-account bus has receiver rules for approved remote workloads. Both routes feed `atlas-pilot-status`, which has a 90-second visibility timeout and a redrive policy of eight receives to `atlas-pilot-status-dead`.

The single observer task uses 20-second long polling in batches of up to five messages, verifies each event against the target binding, persists/deduplicates by EventBridge event ID, publishes to Kafka and deletes the SQS message after successful processing. It retries early events whose receipt has not yet been saved, suppresses further progress after a terminal event and ignores stale ECS event versions. Observation sequencing follows receipt order for each native execution.

## 10. Console, CLI and web delivery

| Entry point | Architecture |
| --- | --- |
| Lambda HTTPS endpoint | [Atlas Connector Console](https://zdrzywjkddpmneagms6iw5chmi0eeccs.lambda-url.ap-south-1.on.aws/) is the URL documented in the onboarding guide. `atlas-pilot-web` is a Python 3.12 ARM64 Lambda with 128 MiB memory, 29-second timeout and reserved concurrency 5. |
| Lambda authentication | Function URL is configured with `AuthType=NONE`. The handler enforces application-level sign-in, a signed IP-bound eight-hour secure session cookie or valid Basic auth, API path allowlists, POST origin checks and upload limits. Browser-specific credentials are accepted only from configured public IPs. |
| Optional CloudFront | HTTPS viewer authentication via CloudFront Function, S3 private assets through OAC, and uncached API requests to the regional API Gateway with the origin bridge header. Availability depends on account verification and provisioning. |
| Private API integration | API Gateway HTTP API routes `ANY /api/{proxy+}` to the VPC Link and Cloud Map SRV service on console port 8081. Gateway throttle settings are 15 requests/second with burst 30. The console validates the bridge credential. |
| Operator tunnel | `connectors/aws/services/tunnel` uses ECS Exec and Session Manager to expose the console at `http://127.0.0.1:18765`. The CLI runs through this interface. |

The console provides an approved-target picker with AWS account and region, job registration/import, command preview, explicit production, trace/observation history and the onboarding guide. The API includes `GET /api/templates`, `GET/POST /api/jobs`, `POST /api/preview/<jobId>`, `POST /api/produce/<runId>`, `GET /api/history` and `GET /api/runs/<runId>`.

**Sources**  
[Web Lambda deployment](connectors/aws/services/infra/host_web.py), [Lambda request handler](connectors/aws/services/infra/web/handler.py), [CloudFront/API configuration](connectors/aws/services/infra/front.py), [Console operator guide](connectors/aws/services/README.md).

## 11. IAM, credentials and authorization

| Identity or secret | Purpose |
| --- | --- |
| `atlas-pilot-execution` | ECS agent image pulls, CloudWatch log writes and retrieval of Kafka password references |
| `atlas-pilot-console` | Job/draft/run/history access, command production via Kafka, console origin credential and ECS Exec channels |
| `atlas-pilot-connector` | Registry reads and run trace writes, Kafka command intake and routing |
| `atlas-pilot-<mode>` | Assigned adapter's registry and relevant execution state, native AWS actions, approved target-role assumption |
| `atlas-pilot-observer` | SQS receive/delete/visibility actions and native event persistence |
| `atlas-pilot-web` | Web Lambda role for edge Parameter Store credentials and Lambda log writes |
| `atlas-pilot-github` | GitHub OIDC delivery, scoped ECR, ECS, S3 publishing and configured CloudFront invalidation |
| Target IAM roles | Resource-scoped workload API permissions and trust for the assigned worker |
| `/atlas/pilot/kafka/connection` | Broker endpoint and public CA configuration |
| `/atlas/pilot/kafka/password/<service>` | ECS-injected SecureString with service-specific SCRAM password |
| `/atlas/pilot/kafka/operator/…` | Operator-only broker recovery material |
| `/atlas/pilot/edge/password` | Pilot web sign-in credential |
| `/atlas/pilot/edge/browser-password` | Optional IP-restricted browser sign-in credential |
| `/atlas/pilot/edge/bridge` | Origin authentication between the web path and private console |
| `/atlas/pilot/targets/<targetRef>/<targetVersion>/external-id` | External ID for the approved target version |

IAM ECS trust restricts tasks to the pilot account and regional ECS source ARNs. DynamoDB role policies limit operations and leading keys according to service ownership. Network controls, temporary AWS credentials, explicit target bindings, topic/group ACLs and event source ARN conditions form the main pilot trust boundaries. The web shared login and shared AWS observation topic are pilot-level controls.

## 12. CI/CD and deployment

```mermaid
flowchart LR
    DEV[Connector source / pull request] --> TEST[Python unit tests + console checks]
    MAIN[Connector main / manual dispatch] --> TEST
    TEST --> OIDC[GitHub Actions OIDC to atlas-pilot-github]
    OIDC --> BUILD[Fingerprint + ARM64 image build]
    BUILD --> ECR[Immutable ECR image and digest]
    ECR --> REV[ECS task definition revision]
    REV --> ROLL[Roll out selected ECS services]
    ROLL --> VERIFY[Verify exact revision and ECS stability]
    VERIFY --> PUBLISH[Sync changed static assets to private S3]
    PUBLISH --> CF[CloudFront invalidation if configured]
    OP[Atlas operator] --> WEB[Package Lambda web endpoint via host_web.py]
    OP --> INFRA[Provision IAM / network / targets / fixtures]
```

The AWS connector's own [Mumbai delivery workflow](connectors/aws/.github/workflows/delivery.yml) runs Python and JavaScript checks. Pushes to connector `main` and manual dispatch can deploy. The pipeline verifies current main, uses GitHub's OIDC identity with the `atlas-pilot-github` role, builds changed ARM64 images by source fingerprint, resolves the immutable ECR digest, preserves existing service configuration and updates ECS task definitions. It verifies service stability and exact revisions before publishing the web assets. Services can be reconciled individually or together.

One-time infrastructure setup and IAM changes run through operator scripts. The Lambda web package is deployed through `infra/host_web.py`. The GitHub workflow syncs CloudFront/S3 static assets. A connector main commit can be reverted and reconciled to roll back the service image. The platform repository tracks the AWS connector snapshot and pinned revision, as documented in [DELIVERY.md](DELIVERY.md).

| Infrastructure entry point | Purpose |
| --- | --- |
| `infra/pilot.py setup` | DynamoDB, SQS, EventBridge rules, ECR, IAM execution role, Batch fixture |
| `infra/broker.py` and `infra/kraft/` | Private Kafka EC2, TLS/SCRAM setup, persistent startup, topics and ACLs |
| `infra/vpn.py` and `infra/wireguard/` | WireGuard service, peer profiles, firewall, security groups and Elastic IP reconciliation |
| `infra/kraft/teams.py` and `infra/kraft/export_team.py` | Team topic and ACL reconciliation, credential verification and private connection bundles |
| `infra/cutover.py` and `infra/archive_msk.py` | Kafka migration, rollback plan and historical MSK archive |
| `infra/bootstrap_ci.py` | GitHub OIDC role and edge parameters |
| `infra/deploy.py` | Initial service IAM and ECS deployment, inactive adapter bootstrap |
| `infra/fixtures.py` | Local ECS, Lambda and Glue fixtures |
| `infra/front.py` | API Gateway/VPC Link/Cloud Map and optional CloudFront |
| `infra/host_web.py` | Lambda Function URL package and web hosting |
| `infra/register_target.py`, `infra/configure_target_account.py` | Cross-account IAM, registry and EventBridge onboarding |
| `infra/release.py`, `infra/rollout.py`, `infra/publish.py` | Image reconciliation, stable rollout verification and web asset publication |

All script paths in the table are relative to [connectors/aws/services](connectors/aws/services).

## 13. Observability, resilience and operational limits

| Component or condition | Behavior and recovery |
| --- | --- |
| Service failure | ECS maintains desired count and deployment rollback. Each adapter is an independent service. |
| Broker failure | A single EC2 broker/controller and replica mean Kafka traffic pauses during failure or restart. The encrypted retained volume and pre-cutover S3 archive support recovery. |
| Broker exhaustion | CPU credit, JVM heap, disk and finite retention limit sustained pilot throughput. |
| Duplicate commands | Conditional attempt claims, recorded submission results and publication markers reduce duplicate AWS execution. ECS also uses the attempt ID as its API idempotency token. |
| Lost submission response | Dispatch can yield `UNKNOWN`. Reconcile against the native job and attempt ID before starting a new attempt. |
| Delayed, duplicate or reordered events | SQS retry, stored receipt correlation, deterministic observations, terminal suppression and ECS version checks. |
| Poison or persistently unresolved event | SQS redrive to `atlas-pilot-status-dead`. Inspect the native execution and delivery history before controlled replay. |
| Remote permission error | Explicit AWS submission errors are surfaced as technical failure evidence, with uncertain errors retained for reconciliation. |
| Logs | ECS log group `/atlas/pilot/services`, separate Lambda groups under `/aws/lambda/`, native Glue logs and broker systemd logs. |
| Run inspection | Console run history, DynamoDB traces and saved observations, Kafka run/attempt correlation and AWS native IDs. |
| Web path availability | SSM console access remains available when the optional CloudFront path is unavailable, provided the console and ECS Exec/SSM access are healthy. |

The pilot uses one task per service, one broker and a single observer sequencer. Production throughput, failover, multi-tenant authorization, end-to-end availability, retention and recovery objectives remain to be validated. Production SLOs, multi-region disaster recovery and production DAG coordinator deployment remain outside the defined pilot infrastructure.

### Verification commands

Run Python service-boundary checks from `connectors/aws/services` after dependencies are installed.

```bash
python3 -m unittest discover -s tests -v
```

With approved pilot credentials, an active private console tunnel and authorized native workloads, the smoke runner can validate end-to-end routing and AWS evidence. It launches real, billable AWS jobs.

```bash
python3 infra/smoke.py batch ec2-ssm lambda-sync lambda-async glue ecs
```

Use a subset of adapters when checking a specific release. The smoke implementation verifies the internal route, worker, attempt, observation sequence and native success evidence. [Pilot guide](connectors/aws/services/README.md#live-verification).

## 14. Java platform and native-worker reference architecture

The repository also includes six independent Java 21/Spring Boot worker applications, a shared connector runtime, contracts, testkit and Terraform modules for future native deployments.

```mermaid
flowchart LR
    A[Atlas coordinator] -->|Pinned request and control| K[Per-worker Kafka command topic]
    K --> W[Private ECS Fargate Java worker]
    W <--> P[(Worker-specific PostgreSQL ledger / outbox)]
    W -->|AWS SDK and scoped target role| N[Native workload]
    N --> E[Native events / SQS as configured]
    E --> W
    W --> O[Per-worker Kafka observation topic]
    O --> A
```

| Reference component | Design |
| --- | --- |
| Coordinator routing and intake | Route catalog, pinned-attempt validation, immutable routing/outbox proposal, observation deduplication and intake validation |
| Worker runtime | Durable command deduplication, submission intent, database leases and fencing, observation sequencing and transactional outbox |
| Kafka | Dedicated command topic `atlas.execution.command.aws.<mode>.v1`, observation topic `atlas.execution.observed.aws.<mode>.v1` and environment-isolated group `atlas-worker-aws-<mode>-v1` |
| Persistence | Worker-owned PostgreSQL credentials and ledger, native receipt lookup and outbox |
| ECS reference module | Private Fargate service with public IP disabled, per-worker task and execution roles, secret references, CloudWatch Logs and deployment circuit breaker |
| Target-account Terraform | Scoped IAM role trusts a specific host worker role, with an approved service/resource policy and optional external ID |
| Native admission | Defaults to zero tasks. Active native mode requires explicit approval plus registered target and dedicated database secret references. Production routing is disabled in the documented route inventory. |
| Local development | Docker Compose Kafka/PostgreSQL and Batch/Glue simulator workers; Java reactor, native conformance tests and integration CLI |

The native Java-worker architecture is a reference and integration path. The Python Mumbai pilot uses the shared AWS command and observation topics, internal adapter topics and DynamoDB. The two implementations have separate release and data-plane contracts as documented in their respective guides.

**Sources**  
[AWS route inventory](connectors/aws/docs/route-inventory.md), [Shared runtime](connector-platform/worker-runtime/README.md), [Coordinator routing and intake](atlas-execution-coordinator/routing-and-intake/README.md), [AWS Terraform reference](connectors/aws/infra/README.md), [Worker service Terraform](connectors/aws/infra/modules/worker-service/main.tf), [Target account Terraform](connectors/aws/infra/target-account/README.md), [Local Compose](connectors/aws/compose/README.md).

## 15. Source of truth

- [AWS connector pilot and operator guide](connectors/aws/services/README.md)
- [AWS pilot resource definitions](connectors/aws/services/infra/pilot.py)
- [Cross-account onboarding guide](connectors/aws/docs/cross-account-onboarding.md)
- [Private Kafka operations](connectors/aws/docs/runbooks/private-kafka.md)
- [Shared Kafka access](connectors/aws/docs/shared-kafka-access.md)
- [Atlas universal connector development standard](connector-platform/contracts/docs/Atlas_Universal_Connector_Development_Standard.md)
- [AWS infrastructure reference](connectors/aws/infra/README.md)
- [Release workflow](DELIVERY.md)
