/* Presentation and onboarding samples for AWS connector types.
 * Registered templates and available targets still come from /api/templates.
 */
(() => {
  const account = "123456789012";
  const region = "ap-southeast-2";
  const atlas = "117889972903";
  const bus = "arn:aws:events:ap-south-1:117889972903:event-bus/atlas-pilot-cross-account";
  const arn = (service, resource) => "arn:aws:" + service + ":" + region + ":" + account + ":" + resource;
  const role = name => "arn:aws:iam::" + account + ":role/" + name;
  const statement = (Action, Resource, Condition = {}) => ({
    Effect: "Allow", Action, Resource,
    Condition: { StringEquals: { "aws:RequestedRegion": region }, ...Condition }
  });
  const policy = statements => ({ Version: "2012-10-17", Statement: statements });
  const pattern = (source, types, detail) => ({
    account: [account], region: [region], source: [source], "detail-type": types, detail
  });

  const catalog = {
    AWS_BATCH_JOB: {
      label: "AWS Batch", mark: "B", mode: "batch", color: "blue",
      description: "Submit a container job to an approved Batch queue and job definition.",
      fields: {
        jobQueueArn: "Batch → Job queues. Copy the enabled queue ARN.",
        jobDefinitionArn: "Batch → Job definitions. Include the exact revision.",
        computeEnvironmentArn: "Batch → Compute environments. Copy the environment attached to the queue."
      },
      target: {
        jobQueueArn: arn("batch", "job-queue/team-test-queue"),
        jobDefinitionArn: arn("batch", "job-definition/team-test-job:1"),
        computeEnvironmentArn: arn("batch", "compute-environment/team-test-compute")
      },
      permissions: target => [
        statement("batch:SubmitJob", [target.jobQueueArn, target.jobDefinitionArn, arn("batch", "job/*")]),
        statement(["batch:DescribeJobQueues", "batch:DescribeComputeEnvironments"], "*")
      ],
      events: target => pattern("aws.batch", ["Batch Job State Change"], {
        jobQueue: [target.jobQueueArn], jobDefinition: [target.jobDefinitionArn]
      }),
      evidence: "Batch Job State Change matched to the submitted job ID, queue and definition."
    },
    EC2_SSM_COMMAND: {
      label: "EC2 / Systems Manager", mark: "S", mode: "ec2-ssm", color: "orange",
      description: "Run an approved SSM command document on a managed EC2 instance.",
      fields: {
        instanceArn: "EC2 → Instances. Copy the managed instance ARN.",
        documentArn: "Systems Manager → Documents. Copy the approved document ARN.",
        documentVersion: "Use the pinned document version as a string.",
        pluginName: "Expected command plugin.",
        documentParameters: "Approved parameter object with arrays of strings."
      },
      target: {
        instanceArn: arn("ec2", "instance/i-0123456789abcdef0"),
        documentArn: arn("ssm", "document/team-test"),
        documentVersion: "1",
        pluginName: "aws:runShellScript",
        documentParameters: {}
      },
      permissions: target => [statement("ssm:SendCommand", [target.instanceArn, target.documentArn])],
      events: target => pattern("aws.ssm", ["EC2 Command Invocation Status-change Notification"], {
        "instance-id": [target.instanceArn.split("/").pop()],
        "document-name": [target.documentArn.split("/").pop()]
      }),
      evidence: "SSM invocation status matched to the command ID and instance."
    },
    LAMBDA_SYNC: {
      label: "Lambda Sync", mark: "λ", mode: "lambda-sync", color: "orange",
      description: "Invoke a function and capture its synchronous response.",
      fields: {
        functionArn: "Lambda → Functions. Include the approved alias or version when used.",
        payload: "Approved request payload object.",
        requireAttemptEcho: "Optional boolean to validate echoed Atlas attempt and request IDs."
      },
      target: { functionArn: arn("lambda", "function:team-test-sync:1"), payload: {}, requireAttemptEcho: false },
      permissions: target => [statement("lambda:InvokeFunction", target.functionArn)],
      events: () => null,
      evidence: "Synchronous invocation returns successfully without FunctionError."
    },
    LAMBDA_ASYNC: {
      label: "Lambda Async", mark: "λ", mode: "lambda-async", color: "orange",
      description: "Submit an asynchronous invocation and follow its destination events.",
      fields: {
        functionArn: "Lambda → Functions. Copy the approved invocation ARN.",
        payload: "Approved payload object. Configure success and failure destinations separately."
      },
      target: { functionArn: arn("lambda", "function:team-test-async:1"), payload: {} },
      permissions: target => [statement("lambda:InvokeFunction", target.functionArn)],
      events: target => pattern("lambda", ["Lambda Function Invocation Result - Success", "Lambda Function Invocation Result - Failure"], {
        requestContext: { functionArn: [target.functionArn, target.functionArn + ":$LATEST"] }
      }),
      evidence: "Lambda success or failure destination matched to the Atlas attempt."
    },
    GLUE_ETL_JOB: {
      label: "AWS Glue", mark: "G", mode: "glue", color: "purple",
      description: "Start an approved Glue ETL job and track its native run state.",
      fields: {
        jobArn: "Glue → ETL jobs. Copy the job ARN.",
        arguments: "Approved string-to-string Glue argument object."
      },
      target: { jobArn: arn("glue", "job/team-test-etl"), arguments: {} },
      permissions: target => [statement("glue:StartJobRun", target.jobArn)],
      events: target => pattern("aws.glue", ["Glue Job State Change"], { jobName: [target.jobArn.split("/").pop()] }),
      evidence: "Glue job state change matched to the job name and native run ID."
    },
    ECS_RUN_TASK: {
      label: "Amazon ECS", mark: "E", mode: "ecs", color: "blue",
      description: "Launch a task on an approved ECS cluster and inspect its container exit codes.",
      fields: {
        clusterArn: "ECS → Clusters. Copy the cluster ARN.",
        taskDefinitionArn: "ECS → Task definitions. Include the pinned revision.",
        launchType: "Use FARGATE, EC2 or an approved capacity provider strategy.",
        subnets: "Approved subnet IDs.",
        securityGroups: "Approved security group IDs.",
        passRoleArns: "Exact task and execution role ARNs.",
        requiredContainers: "Containers required to complete successfully.",
        assignPublicIp: "ENABLED or DISABLED, as approved for the workload."
      },
      target: {
        clusterArn: arn("ecs", "cluster/team-test"),
        taskDefinitionArn: arn("ecs", "task-definition/team-test:1"),
        launchType: "FARGATE",
        subnets: ["subnet-0123456789abcdef0"],
        securityGroups: ["sg-0123456789abcdef0"],
        passRoleArns: [role("TeamTaskRole"), role("TeamExecutionRole")],
        requiredContainers: ["app"],
        assignPublicIp: "DISABLED"
      },
      permissions: target => [
        statement("ecs:RunTask", target.taskDefinitionArn, { ArnEquals: { "ecs:cluster": target.clusterArn } }),
        statement("iam:PassRole", target.passRoleArns, {
          StringEquals: { "aws:RequestedRegion": region, "iam:PassedToService": "ecs-tasks.amazonaws.com" }
        })
      ],
      events: target => pattern("aws.ecs", ["ECS Task State Change"], {
        clusterArn: [target.clusterArn], taskDefinitionArn: [target.taskDefinitionArn]
      }),
      evidence: "ECS task state change matched to cluster and task; required containers exit successfully."
    }
  };

  function info(kind) {
    return catalog[kind] || {
      label: String(kind || "AWS").replaceAll("_", " "),
      mark: "A", color: "blue", description: "Execute a registered AWS workload."
    };
  }

  function sample(kind) {
    const connector = catalog[kind];
    if (!connector) return null;
    const targetRef = "team-" + connector.mode + "-test";
    const source = "arn:aws:iam::" + atlas + ":role/atlas-pilot-" + connector.mode;
    const target = structuredClone(connector.target);
    const handoff = {
      environment: "test",
      ownerContact: "REPLACE_WITH_TEAM_CONTACT",
      tenantId: "finance",
      applicationId: "reconciliation",
      nodeId: "transform",
      jobType: kind,
      jobDefinitionVersion: 1,
      targetRef,
      targetVersion: 1,
      accountId: account,
      region,
      targetRoleArn: role("AtlasWorkerRole"),
      atlasSourceRoleArn: source,
      externalIdRef: "/atlas/pilot/targets/" + targetRef + "/1/external-id",
      target,
      parameterSchema: {},
      submissionDeadlineSeconds: 600,
      completionEvidence: connector.evidence,
      smokeTest: "Run the approved test job and confirm SUCCEEDED in Atlas."
    };
    return {
      handoff,
      trust: policy([{
        Effect: "Allow", Principal: { AWS: source }, Action: "sts:AssumeRole",
        Condition: { StringEquals: { "sts:ExternalId": "REPLACE_WITH_ATLAS_ISSUED_EXTERNAL_ID" } }
      }]),
      permissions: policy(connector.permissions(target)),
      event: connector.events(target),
      receiver: bus
    };
  }

  window.atlasConnectors = { catalog, info, sample };
})();
