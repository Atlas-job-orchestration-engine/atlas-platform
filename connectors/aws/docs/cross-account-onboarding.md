# Run Atlas jobs in your AWS account

Your team owns the AWS job and creates a role for the Atlas adapter to assume. Atlas supplies the source role ARN and a unique external ID for each account and role registration. During execution, AWS STS issues temporary credentials for the approved target role. The job runs and is billed in your account. [AWS cross-account role guidance](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_common-scenarios_third-party.html)

**Availability.** The role and registration instructions below prepare a team-owned target. The deployed Mumbai pilot accepts only its configured pilot resources and uses local ECS task roles. It needs cross-account role assumption, an approved target registry, and cross-account observation routing before a new team target can run. The repository already has a Terraform role template and a Java STS client that can be used when configuring a native deployment.

## 1. Get the Atlas source role and external ID

Use the exact source ARN for the environment and adapter that will run the job. These are the current Mumbai adapter task roles. Confirm the intended environment and obtain the external ID from the Atlas owner before applying the trust policy.

| Job type | Mumbai Atlas source role ARN |
| --- | --- |
| `AWS_BATCH_JOB` | `arn:aws:iam::117889972903:role/atlas-pilot-batch` |
| `EC2_SSM_COMMAND` | `arn:aws:iam::117889972903:role/atlas-pilot-ec2-ssm` |
| `LAMBDA_SYNC` | `arn:aws:iam::117889972903:role/atlas-pilot-lambda-sync` |
| `LAMBDA_ASYNC` | `arn:aws:iam::117889972903:role/atlas-pilot-lambda-async` |
| `GLUE_ETL_JOB` | `arn:aws:iam::117889972903:role/atlas-pilot-glue` |
| `ECS_RUN_TASK` | `arn:aws:iam::117889972903:role/atlas-pilot-ecs` |

Atlas supplies a different external ID for each registered trust boundary. Use it as provided. The external ID binds the assumption to your registration. IAM policies and resource ARNs determine which work the role can perform.

## 2. Create a role in your account

A teammate with IAM provisioning permission can use **IAM → Roles → Create role → Custom trust policy** or the [target-account Terraform template](../infra/target-account/README.md). Replace the principal with the ARN from step 1 and replace the external ID. This example is for Batch.

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {
      "AWS": "arn:aws:iam::117889972903:role/atlas-pilot-batch"
    },
    "Action": "sts:AssumeRole",
    "Condition": {
      "StringEquals": {"sts:ExternalId": "REPLACE_WITH_ATLAS_ISSUED_EXTERNAL_ID"}
    }
  }]
}
```

Attach a permissions policy for the specific job. Each row shows the submission permissions and information to provide. Add read or cancellation permissions only if your agreed integration uses them.

| Workload | Submission permission and scope | Target details for Atlas |
| --- | --- | --- |
| Batch | `batch:SubmitJob` on the queue, pinned job definition, and created jobs in the target account and region | Queue ARN, job definition ARN with revision, expected compute environment, permitted parameters |
| EC2 / SSM | `ssm:SendCommand` on the managed instance(s) and a dedicated, reviewed SSM document | Instance or managed-node ARN, document ARN/name and version, expected plugin, permitted parameters. Provide the workload through the document |
| Lambda Sync | `lambda:InvokeFunction` on the exact function ARN used in the request | Function ARN including the approved alias or version if applicable, request schema, timeout, success criteria |
| Lambda Async | `lambda:InvokeFunction` on the exact function ARN used in the request | Function ARN including alias/version if applicable, request schema, maximum event age, retries and success/failure destinations |
| Glue | `glue:StartJobRun` on the exact job ARN | Job name and ARN, approved arguments, timeout and expected job states. The Glue job has its own runtime role |
| ECS | `ecs:RunTask` on the exact task-definition revision with an `ecs:cluster` condition. `iam:PassRole` for only the task and execution role ARNs actually required, with `iam:PassedToService` set to `ecs-tasks.amazonaws.com` | Cluster ARN, task-definition ARN with revision, launch type or capacity provider, subnets, security groups, task and execution role ARNs, essential container and exit criteria |

Example Batch permissions for a test queue in account `123456789012`. Replace all workload ARNs with yours. The job ARN covers the ID assigned by AWS at submission. Atlas also needs to grant its source role `sts:AssumeRole` on the exact target role ARN. Both sides are required.

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": "batch:SubmitJob",
    "Resource": [
      "arn:aws:batch:ap-south-1:123456789012:job-queue/team-test",
      "arn:aws:batch:ap-south-1:123456789012:job-definition/team-test:4",
      "arn:aws:batch:ap-south-1:123456789012:job/*"
    ],
    "Condition": {"StringEquals": {"aws:RequestedRegion": "ap-south-1"}}
  }]
}
```

[Batch IAM actions](https://docs.aws.amazon.com/service-authorization/latest/reference/list_awsbatch.html) · [ECS IAM actions](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonelasticcontainerservice.html) · [SSM IAM actions](https://docs.aws.amazon.com/service-authorization/latest/reference/list_ssm.html)

## 3. Fill in the job handoff

Send this form to your Atlas operator. Include the exact target configuration from the table above. Save your own copy for later changes.

```yaml
environment: test
ownerContact: replace-with-team-contact
tenantId: replace-with-atlas-tenant
applicationId: replace-with-application
nodeId: replace-with-job-name-in-atlas
jobType: AWS_BATCH_JOB
jobDefinitionVersion: 1
targetRef: team-batch-test
targetVersion: 1
accountId: "123456789012"
region: ap-south-1
targetRoleArn: arn:aws:iam::123456789012:role/atlas-team-batch-test
atlasSourceRoleArn: arn:aws:iam::117889972903:role/atlas-pilot-batch
externalIdRef: replace-with-atlas-registration-reference
target:
  jobQueueArn: arn:aws:batch:ap-south-1:123456789012:job-queue/team-test
  jobDefinitionArn: arn:aws:batch:ap-south-1:123456789012:job-definition/team-test:4
  computeEnvironmentArn: replace-with-compute-environment-arn
parameterSchema: {}
submissionDeadlineSeconds: 600
completionEvidence: Batch Job State Change for the submitted job ID
smokeTest: Run the approved test job and verify a terminal SUCCEEDED observation
```

This is an intake form for registry setup. After Atlas enables the binding, use the registered `tenantId`, `applicationId`, `nodeId`, `jobType`, `targetRef`, and versions when building a command. Role ARNs, external IDs and AWS credentials stay in the onboarding configuration. Kafka command records carry the registered job reference and attempt identity. [Kafka publishing guide](shared-kafka-access.md)

## 4. Route observations and validate

| Job type | Completion signal |
| --- | --- |
| Batch | EventBridge Batch Job State Change matched by queue, job definition and submitted job ID |
| EC2 / SSM | EventBridge command invocation status matched to the command ID and managed node |
| Lambda Sync | The synchronous response, including `FunctionError` and the registered response criteria |
| Lambda Async | A Lambda async success or failure destination. Treat the initial HTTP 202 as submission only |
| Glue | EventBridge Glue Job State Change matched by job and run ID |
| ECS | EventBridge ECS Task State Change matched by task ARN, cluster, definition and attempt. Check the required container exit codes when the task stops |

For EventBridge-based adapters, agree on the target account, region, event types and resources with Atlas. The workload team configures the source rule and forwarding role. Atlas provides the receiving event bus ARN, limits its resource policy to the approved sender, and configures the receiver and correlation rules. The event may arrive before the submission receipt is saved, so use the existing retry and deduplication pattern. [Cross-account EventBridge routing](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-cross-account.html) · [Lambda async destinations](https://docs.aws.amazon.com/lambda/latest/dg/invocation-async-retain-records.html)

Before enabling regular jobs, Atlas verifies that the adapter can assume your role with the assigned external ID, that an incorrect external ID is rejected, and that unrelated targets are denied. Run the approved smoke job through Kafka and match its terminal observation to the native AWS record. Confirm your organization policies allow the required APIs. The Mumbai pilot previously returned an organization-level deny for Glue creation and execution, so a live Glue success still needs an account with those actions authorized.
