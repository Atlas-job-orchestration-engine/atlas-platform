# Atlas AWS cross-account job onboarding

Use this guide to share an AWS job with Atlas and run it from the [Atlas Connector Console](https://zdrzywjkddpmneagms6iw5chmi0eeccs.lambda-url.ap-south-1.on.aws/). Atlas executes jobs in the registered AWS account and region.

## 1. Send the job details to Atlas

Send one JSON object per job. Use this same JSON for upload after Atlas approves the target. Replace the example account, region, role, resource ARNs and team contact with your own. Agree on the Atlas IDs, versions and external ID reference with Atlas.

**Batch example (test job)**

```json
{
  "environment": "test",
  "ownerContact": "REPLACE_WITH_TEAM_CONTACT",
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "nodeId": "transform",
  "jobType": "AWS_BATCH_JOB",
  "jobDefinitionVersion": 1,
  "targetRef": "team-batch-test",
  "targetVersion": 1,
  "accountId": "123456789012",
  "region": "ap-southeast-2",
  "targetRoleArn": "arn:aws:iam::123456789012:role/AtlasBatchWorkerRole",
  "atlasSourceRoleArn": "arn:aws:iam::117889972903:role/atlas-pilot-batch",
  "externalIdRef": "/atlas/pilot/targets/team-batch-test/1/external-id",
  "target": {
    "jobQueueArn": "arn:aws:batch:ap-southeast-2:123456789012:job-queue/team-test-queue",
    "jobDefinitionArn": "arn:aws:batch:ap-southeast-2:123456789012:job-definition/team-test-job:1",
    "computeEnvironmentArn": "arn:aws:batch:ap-southeast-2:123456789012:compute-environment/team-test-compute"
  },
  "parameterSchema": {},
  "submissionDeadlineSeconds": 600,
  "completionEvidence": "Batch Job State Change for the submitted job ID",
  "smokeTest": "Run team-test-job:1 and confirm SUCCEEDED in Atlas"
}
```

| Fields | What to enter |
| --- | --- |
| `environment`, `ownerContact` | Test/production environment and owning team's contact. |
| `tenantId`, `applicationId`, `nodeId` | Agreed Atlas tenant, application and job/step IDs. Use 1–128 letters, numbers, dots, hyphens or underscores. |
| `jobType`, `target` | Choose from the table below and provide the exact AWS resource details. |
| `targetRef`, `targetVersion` | Atlas-approved target identifier and version. Start at 1. Changes to account, region, role or target configuration require a new target version and approval. |
| `jobDefinitionVersion` | Start at 1. Increase for changes to a saved job definition. |
| `accountId`, `region`, `targetRoleArn` | Your workload's 12-digit AWS account ID, AWS region and IAM role ARN. |
| `atlasSourceRoleArn`, `externalIdRef` | Atlas worker ARN and registration reference issued by Atlas. Put the actual external ID in the IAM trust policy. |
| `parameterSchema`, `submissionDeadlineSeconds` | Use `{}` for the current test interface and an integer between 30 and 86,400, such as 600. |
| `completionEvidence`, `smokeTest` | Expected terminal signal and how to verify one test execution. |

### Fields and permissions for all six AWS job types

Switch the AWS Console to the workload account and region.

| Job type | Find these values in AWS and send them under `target` | Permissions on your target role |
| --- | --- | --- |
| `AWS_BATCH_JOB` | **Batch → Job queues / Job definitions / Compute environments**. `jobQueueArn`, `jobDefinitionArn` with revision, `computeEnvironmentArn`. The queue must be enabled and linked to the specified compute environment. | `batch:SubmitJob` on the queue, pinned definition and regional `job/*`. `batch:DescribeJobQueues` and `batch:DescribeComputeEnvironments` on `*`, restricted to the target region. |
| `EC2_SSM_COMMAND` | **Systems Manager → Fleet Manager / Documents**. `instanceArn`, `documentArn`, `documentVersion` (quoted numeric string), `pluginName`, `documentParameters` (approved parameter object, values are arrays of strings). | `ssm:SendCommand` on the exact instance and document. The instance needs working SSM management. |
| `LAMBDA_SYNC` | **Lambda → Functions**. `functionArn`, including alias/version if used, `payload` (object), optional `requireAttemptEcho` (boolean). | `lambda:InvokeFunction` on the invoked ARN. |
| `LAMBDA_ASYNC` | **Lambda → Functions / Asynchronous invocation**. `functionArn`, `payload` (object). Configure success and failure destinations. | `lambda:InvokeFunction` on the ARN. Grant the function's execution role permission to publish destination events. |
| `GLUE_ETL_JOB` | **Glue → ETL jobs**. `jobArn`, `arguments` (string-to-string object with Glue argument names). | `glue:StartJobRun` on the exact job ARN. |
| `ECS_RUN_TASK` | **ECS → Clusters / Task definitions**. `clusterArn`, `taskDefinitionArn` with revision, `subnets`, `securityGroups`, `requiredContainers`, `passRoleArns` (arrays), `launchType` or `capacityProviderStrategy`, optional `assignPublicIp` (`ENABLED` or `DISABLED`). | `ecs:RunTask` on the revision with an `ecs:cluster` condition. `iam:PassRole` on the listed task/execution roles with `iam:PassedToService` = `ecs-tasks.amazonaws.com`. |

## 2. Create or update your target IAM role

In your AWS account, open **IAM → Roles → Create role → Custom trust policy**, or edit the existing role's **Trust relationships**. Trust the exact Atlas worker ARN for your job type.

| Job type | Atlas source role ARN |
| --- | --- |
| `AWS_BATCH_JOB` | `arn:aws:iam::117889972903:role/atlas-pilot-batch` |
| `EC2_SSM_COMMAND` | `arn:aws:iam::117889972903:role/atlas-pilot-ec2-ssm` |
| `LAMBDA_SYNC` | `arn:aws:iam::117889972903:role/atlas-pilot-lambda-sync` |
| `LAMBDA_ASYNC` | `arn:aws:iam::117889972903:role/atlas-pilot-lambda-async` |
| `GLUE_ETL_JOB` | `arn:aws:iam::117889972903:role/atlas-pilot-glue` |
| `ECS_RUN_TASK` | `arn:aws:iam::117889972903:role/atlas-pilot-ecs` |

**Trust policy example for Batch** (use the actual external ID issued by Atlas).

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
      "StringEquals": {
        "sts:ExternalId": "REPLACE_WITH_ATLAS_ISSUED_EXTERNAL_ID"
      }
    }
  }]
}
```

Attach the corresponding workload permissions under **Permissions → Add permissions → Create inline policy → JSON**. Keep existing approved role statements.

**Complete Batch permissions example for the resources in section 1**

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "batch:SubmitJob",
      "Resource": [
        "arn:aws:batch:ap-southeast-2:123456789012:job-queue/team-test-queue",
        "arn:aws:batch:ap-southeast-2:123456789012:job-definition/team-test-job:1",
        "arn:aws:batch:ap-southeast-2:123456789012:job/*"
      ],
      "Condition": {"StringEquals": {"aws:RequestedRegion": "ap-southeast-2"}}
    },
    {
      "Effect": "Allow",
      "Action": [
        "batch:DescribeJobQueues",
        "batch:DescribeComputeEnvironments"
      ],
      "Resource": "*",
      "Condition": {"StringEquals": {"aws:RequestedRegion": "ap-southeast-2"}}
    }
  ]
}
```

Atlas grants `sts:AssumeRole` to its source role and approves your binding. Both AWS accounts must authorize the assumption. Your organization policies and permissions boundary must also allow the operation. [AWS cross-account IAM](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_evaluation-logic-cross-account.html)

## 3. Configure completion events

For asynchronous jobs, create an EventBridge rule on the **default event bus in your workload region**. Filter events to the approved workload and forward them to this Atlas event bus:

`arn:aws:events:ap-south-1:117889972903:event-bus/atlas-pilot-cross-account`

| Job type | EventBridge source / detail type |
| --- | --- |
| Batch | `aws.batch` / Batch Job State Change (queue and job definition) |
| EC2 / SSM | `aws.ssm` / EC2 Command Invocation Status-change Notification (instance and document) |
| Lambda Async | `lambda` / Lambda Function Invocation Result - Success and - Failure (function ARN). Set both Lambda destinations to the source event bus. |
| Glue | `aws.glue` / Glue Job State Change (job name) |
| ECS | `aws.ecs` / ECS Task State Change (cluster and task definition) |
| Lambda Sync | Synchronous response provides completion. |

Under the rule's target, choose **EventBridge event bus → Event bus in a different account or Region** and use a role named `AtlasEventForwarderRole` in your workload account. The role trusts the EventBridge service for the rule and has this policy.

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": "events:PutEvents",
    "Resource": "arn:aws:events:ap-south-1:117889972903:event-bus/atlas-pilot-cross-account"
  }]
}
```

Atlas authorizes this specific forwarding role on its receiving event bus. [EventBridge cross-account and cross-region setup](https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-cross-account.html)

## 4. Register and run

1. Confirm the IAM role and EventBridge setup are complete with Atlas.
2. In the web console, select **Register jobs**, choose your approved account/region/target or upload the same handoff JSON, and save. Atlas generates `schemaVersion: 1` and the registered `aws` binding.
3. Select the job and click **Produce command**. The terminal shows submission progress and completion.

Keep the same job JSON, target reference and versions for repeat tests. Each new execution receives fresh `jobRunId`, `attemptId` and event IDs for correlation. An `AccessDenied` with `nativeExecutionId: null` means AWS rejected the submission before assigning an execution ID. Ask Atlas for the failed API name and verify its matching permission.

### Built-in Mumbai test

The six Mumbai templates are available immediately. Choose a template to copy the executable JSON. For example:

```json
{
  "schemaVersion": 1,
  "tenantId": "finance",
  "applicationId": "reconciliation",
  "nodeId": "transform-batch",
  "jobType": "AWS_BATCH_JOB",
  "jobDefinitionVersion": 1,
  "targetRef": "mumbai-batch",
  "targetVersion": 1,
  "effectivePriority": "STANDARD",
  "parameterSchemaRef": "batch-parameters-v1",
  "observationPolicyRef": "batch-evidence-v1",
  "exitCriteriaRef": "finance-checks-v1",
  "parameters": {},
  "submissionDeadlineSeconds": 600,
  "aws": {
    "accountId": "117889972903",
    "region": "ap-south-1",
    "roleArn": "arn:aws:iam::117889972903:role/atlas-pilot-batch",
    "credentialRef": "ecs-task-role",
    "resourceArn": "arn:aws:batch:ap-south-1:117889972903:job-queue/atlas-pilot",
    "configuration": {
      "jobDefinitionArn": "arn:aws:batch:ap-south-1:117889972903:job-definition/atlas-pilot:1"
    }
  }
}
```
