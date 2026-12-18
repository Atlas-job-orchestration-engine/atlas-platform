"""Idempotent AWS pilot resources. Run with the atlas-demo profile in Mumbai."""

import json
import os
import sys
import time

import boto3

REGION = "ap-south-1"
ACCOUNT = "117889972903"
NAME = "atlas-pilot"
CLUSTER = "atlas-aws-demo-jobs"
INTERNAL = "atlas-pilot-aws-internal"
MAIN = "atlas-pilot-kafka"
SUBNETS = ["subnet-071aa4bc2ebb3de6c", "subnet-0ebc6471ca6a10025"]
GROUP = "sg-092a987fa5a47c189"
INSTANCE = "i-095c14a135a85fa94"
TABLE = NAME + "-jobs"
QUEUE = NAME + "-status"
REGISTRY = f"{ACCOUNT}.dkr.ecr.{REGION}.amazonaws.com"
EXTRA = ("lambda-sync", "lambda-async", "glue", "ecs")
SERVICES = ("connector", "batch", "ec2-ssm", "observer", "console", *EXTRA)
COMMAND = "atlas.execution.command.aws.v1"
OBSERVED = "atlas.execution.observed.aws.v1"
WORK = {mode: f"atlas.internal.aws.{mode}.v1" for mode in ("batch", "ec2-ssm", *EXTRA)}
profile = None if os.getenv("GITHUB_ACTIONS") == "true" else os.getenv("AWS_PROFILE", "atlas-demo")
session = boto3.Session(profile_name=profile, region_name=REGION)
if session.client("sts").get_caller_identity()["Account"] != ACCOUNT:
    raise SystemExit("Select the Mumbai Atlas pilot account")
iam, kafka, sqs, events, batch, ecr, ecs, logs, dynamo = [
    session.client(name)
    for name in ("iam", "kafka", "sqs", "events", "batch", "ecr", "ecs", "logs", "dynamodb")
]
tags = {"Project": "atlas", "Environment": "pilot"}
tag_list = [{"Key": k, "Value": v} for k, v in tags.items()]
batch_prefix = f"arn:aws:batch:{REGION}:{ACCOUNT}:"
queue_arn = batch_prefix + "job-queue/atlas-pilot"
definition = batch_prefix + "job-definition/atlas-pilot:1"
instance_arn = f"arn:aws:ec2:{REGION}:{ACCOUNT}:instance/{INSTANCE}"
table_arn = f"arn:aws:dynamodb:{REGION}:{ACCOUNT}:table/{TABLE}"
queue_id = f"arn:aws:sqs:{REGION}:{ACCOUNT}:{QUEUE}"
group = "/atlas/pilot/services"
functions = {
    s: f"arn:aws:lambda:{REGION}:{ACCOUNT}:function:{NAME}-test-{s}"
    for s in ("lambda-sync", "lambda-async")
}
glue_name = NAME + "-test-glue"
glue_arn = f"arn:aws:glue:{REGION}:{ACCOUNT}:job/{glue_name}"
test_family = NAME + "-test-ecs"
test_task = f"arn:aws:ecs:{REGION}:{ACCOUNT}:task-definition/{test_family}:1"
cluster_arn = f"arn:aws:ecs:{REGION}:{ACCOUNT}:cluster/{CLUSTER}"
test_sg = "sg-0b99c985d1e0a6cb0"


def policy(statements):
    return json.dumps({"Version": "2012-10-17", "Statement": statements})


def allow(actions, resources):
    return {"Effect": "Allow", "Action": actions, "Resource": resources}


def role(name, statements, principal="ecs-tasks"):
    role_name = NAME + "-" + name
    statement = {
        "Effect": "Allow",
        "Principal": {"Service": principal + ".amazonaws.com"},
        "Action": "sts:AssumeRole",
    }
    if principal == "ecs-tasks":
        statement["Condition"] = {
            "StringEquals": {"aws:SourceAccount": ACCOUNT},
            "ArnLike": {"aws:SourceArn": f"arn:aws:ecs:{REGION}:{ACCOUNT}:*"},
        }
    trust = policy([statement])
    try:
        iam.create_role(RoleName=role_name, AssumeRolePolicyDocument=trust, Tags=tag_list)
    except iam.exceptions.EntityAlreadyExistsException:
        existing = iam.get_role(RoleName=role_name)["Role"]
        if not all(tag in existing["Tags"] for tag in tag_list):
            raise RuntimeError("Role outside pilot ownership")
    iam.put_role_policy(RoleName=role_name, PolicyName="AtlasPilot", PolicyDocument=policy(statements))
    return f"arn:aws:iam::{ACCOUNT}:role/{role_name}"


def setup():
    try:
        dynamo.create_table(
            TableName=TABLE,
            BillingMode="PAY_PER_REQUEST",
            KeySchema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[{"AttributeName": key, "AttributeType": "S"} for key in ("pk", "sk")],
            Tags=tag_list,
        )
    except dynamo.exceptions.ResourceInUseException:
        pass
    try:
        logs.create_log_group(logGroupName=group, tags=tags)
    except logs.exceptions.ResourceAlreadyExistsException:
        pass
    logs.put_retention_policy(logGroupName=group, retentionInDays=14)
    for service in SERVICES:
        try:
            ecr.create_repository(
                repositoryName=NAME + "/" + service, imageTagMutability="IMMUTABLE", tags=tag_list
            )
        except ecr.exceptions.RepositoryAlreadyExistsException:
            pass
    execution = role(
        "execution",
        [
            allow("ecr:GetAuthorizationToken", "*"),
            allow(
                ["ecr:GetDownloadUrlForLayer", "ecr:BatchGetImage", "ecr:BatchCheckLayerAvailability"],
                f"arn:aws:ecr:{REGION}:{ACCOUNT}:repository/{NAME}/*",
            ),
            allow(
                ["logs:CreateLogStream", "logs:PutLogEvents"],
                f"arn:aws:logs:{REGION}:{ACCOUNT}:log-group:{group}:*",
            ),
        ],
    )
    sqs.create_queue(QueueName=QUEUE + "-dead", tags=tags)["QueueUrl"]
    url = sqs.create_queue(
        QueueName=QUEUE,
        tags=tags,
        Attributes={
            "VisibilityTimeout": "90",
            "RedrivePolicy": json.dumps(
                {"deadLetterTargetArn": queue_id + "-dead", "maxReceiveCount": "8"}
            ),
        },
    )["QueueUrl"]
    configure_events(url)
    setup_batch(execution)


def configure_events(url):
    rules = {
        "lambda-async": {
            "source": ["lambda"],
            "detail-type": [
                "Lambda Function Invocation Result - Success",
                "Lambda Function Invocation Result - Failure",
            ],
            "detail": {
                "requestContext": {
                    "functionArn": [
                        functions["lambda-async"],
                        {"prefix": functions["lambda-async"] + ":"},
                    ]
                }
            },
        },
        "glue": {
            "source": ["aws.glue"],
            "detail-type": ["Glue Job State Change"],
            "detail": {"jobName": [glue_name]},
        },
        "ecs": {
            "source": ["aws.ecs"],
            "detail-type": ["ECS Task State Change"],
            "detail": {"clusterArn": [cluster_arn], "taskDefinitionArn": [test_task]},
        },
        "batch": {
            "source": ["aws.batch"],
            "detail-type": ["Batch Job State Change"],
            "detail": {"jobQueue": [queue_arn]},
        },
        "ec2-ssm": {
            "source": ["aws.ssm"],
            "detail-type": ["EC2 Command Invocation Status-change Notification"],
            "detail": {"instance-id": [INSTANCE], "document-name": ["AWS-RunShellScript"]},
        },
    }
    statements = []
    for mode, pattern in rules.items():
        rule = NAME + "-" + mode + "-status"
        arn = events.put_rule(
            Name=rule, State="ENABLED", EventPattern=json.dumps(pattern), Tags=tag_list
        )["RuleArn"]
        statements.append(
            {
                "Effect": "Allow",
                "Principal": {"Service": "events.amazonaws.com"},
                "Action": "sqs:SendMessage",
                "Resource": queue_id,
                "Condition": {"ArnEquals": {"aws:SourceArn": arn}},
            }
        )
        result = events.put_targets(Rule=rule, Targets=[{"Id": "status", "Arn": queue_id}])
        if result["FailedEntryCount"]:
            raise RuntimeError(result["FailedEntries"])
    # Cross-account receiver rules are registered independently of the built-in fixtures.
    current = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["Policy"])["Attributes"]
    previous = json.loads(current.get("Policy") or '{"Statement": []}')["Statement"]
    statements.extend(item for item in previous if item.get("Sid", "").startswith("AtlasCross"))
    sqs.set_queue_attributes(QueueUrl=url, Attributes={"Policy": policy(statements)})


def setup_batch(execution):
    if not batch.describe_compute_environments(computeEnvironments=[NAME])["computeEnvironments"]:
        batch.create_compute_environment(
            computeEnvironmentName=NAME,
            type="MANAGED",
            state="ENABLED",
            computeResources={
                "type": "FARGATE",
                "maxvCpus": 4,
                "subnets": SUBNETS,
                "securityGroupIds": ["sg-0b99c985d1e0a6cb0"],
            },
            tags=tags,
        )
    for _ in range(40):
        env = batch.describe_compute_environments(computeEnvironments=[NAME])["computeEnvironments"][0]
        if env["status"] == "VALID":
            break
        if env["status"] == "INVALID":
            raise RuntimeError(env["statusReason"])
        time.sleep(5)
    if not batch.describe_job_queues(jobQueues=[NAME])["jobQueues"]:
        batch.create_job_queue(
            jobQueueName=NAME,
            priority=1,
            state="ENABLED",
            tags=tags,
            computeEnvironmentOrder=[{"order": 1, "computeEnvironment": env["computeEnvironmentArn"]}],
        )
    if not batch.describe_job_definitions(jobDefinitionName=NAME, status="ACTIVE")["jobDefinitions"]:
        batch.register_job_definition(
            jobDefinitionName=NAME,
            type="container",
            platformCapabilities=["FARGATE"],
            tags=tags,
            containerProperties={
                "image": "public.ecr.aws/docker/library/busybox:1.37",
                "command": ["sleep", "15"],
                "resourceRequirements": [
                    {"type": "VCPU", "value": "0.25"},
                    {"type": "MEMORY", "value": "512"},
                ],
                "networkConfiguration": {"assignPublicIp": "ENABLED"},
                "executionRoleArn": execution,
                "logConfiguration": {
                    "logDriver": "awslogs",
                    "options": {
                        "awslogs-group": group,
                        "awslogs-region": REGION,
                        "awslogs-stream-prefix": "batch-test",
                    },
                },
            },
        )
    dynamo.get_waiter("table_exists").wait(TableName=TABLE)
    print("Pilot tables, queues, event rules, repositories and Batch fixture ready", flush=True)


def clusters():
    return {
        c["ClusterName"]: c for c in kafka.list_clusters_v2(ClusterNameFilter=NAME)["ClusterInfoList"]
    }


def internal_cluster():
    if INTERNAL not in clusters():
        kafka.create_cluster(
            ClusterName=INTERNAL,
            KafkaVersion="3.9.x.kraft",
            NumberOfBrokerNodes=2,
            BrokerNodeGroupInfo={
                "InstanceType": "kafka.m7g.large",
                "ClientSubnets": ["subnet-0ded7aff0df2830eb", "subnet-0fb21f7781fd127a2"],
                "SecurityGroups": ["sg-0ce2cd8aefeaaf06e"],
                "StorageInfo": {"EbsStorageInfo": {"VolumeSize": 20}},
            },
            ClientAuthentication={
                "Sasl": {"Iam": {"Enabled": True}},
                "Unauthenticated": {"Enabled": False},
            },
            EncryptionInfo={"EncryptionInTransit": {"ClientBroker": "TLS", "InCluster": True}},
            EnhancedMonitoring="PER_BROKER",
            Tags=tags,
        )
    print("Internal cluster requested", flush=True)


def topics():
    for name, names in [(MAIN, [COMMAND, OBSERVED]), (INTERNAL, WORK.values())]:
        while True:
            cluster = clusters()[name]
            if cluster["State"] != "CREATING":
                break
            print(name, "provisioning", flush=True)
            time.sleep(35)
        if cluster["State"] != "ACTIVE":
            raise RuntimeError(cluster["State"])
        arn = cluster["ClusterArn"]
        existing = {t["TopicName"] for t in kafka.list_topics(ClusterArn=arn)["Topics"]}
        for topic in names:
            if topic not in existing:
                kafka.create_topic(
                    ClusterArn=arn, TopicName=topic, PartitionCount=3, ReplicationFactor=2
                )
            print(name, topic, flush=True)


if __name__ == "__main__":
    {"setup": setup, "topics": topics, "internal": internal_cluster}[sys.argv[1]]()
