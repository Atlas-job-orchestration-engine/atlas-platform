"""Build & independently roll out any subset of the Mumbai pilot services."""

import base64
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from kafka_endpoint import container_settings, registered_connection
from pilot import (
    ACCOUNT,
    CLUSTER,
    COMMAND,
    EXTRA,
    GROUP,
    INTERNAL,
    MAIN,
    NAME,
    OBSERVED,
    QUEUE,
    REGION,
    REGISTRY,
    SERVICES,
    SUBNETS,
    TABLE,
    WORK,
    allow,
    cluster_arn,
    clusters,
    configure_events,
    definition,
    ecr,
    ecs,
    functions,
    glue_arn,
    glue_name,
    group,
    instance_arn,
    kafka,
    queue_arn,
    queue_id,
    role,
    sqs,
    table_arn,
    tag_list,
    test_sg,
    test_task,
)


def task_role(service):
    return f"arn:aws:iam::{ACCOUNT}:role/{NAME}-{service}"


def targets():
    common = {"accountId": ACCOUNT, "region": REGION}

    def binding(name, arn, config):
        return {
            **common,
            "roleArn": task_role(name),
            "credentialRef": "ecs-task-role",
            "resourceArn": arn,
            "configuration": config,
        }

    return {
        "lambda-sync": binding(
            "lambda-sync", functions["lambda-sync"], {"invocationType": "RequestResponse"}
        ),
        "lambda-async": binding("lambda-async", functions["lambda-async"], {"invocationType": "Event"}),
        "glue": binding("glue", glue_arn, {"jobName": glue_name}),
        "ecs": binding(
            "ecs",
            test_task,
            {
                "clusterArn": cluster_arn,
                "subnets": SUBNETS,
                "securityGroup": test_sg,
                "container": "probe",
            },
        ),
        "batch": {
            **common,
            "roleArn": task_role("batch"),
            "credentialRef": "ecs-task-role",
            "resourceArn": queue_arn,
            "configuration": {"jobDefinitionArn": definition},
        },
        "ec2-ssm": {
            **common,
            "roleArn": task_role("ec2-ssm"),
            "credentialRef": "ecs-task-role",
            "resourceArn": instance_arn,
            "configuration": {
                "documentName": "AWS-RunShellScript",
                "documentVersion": "1",
                "template": "sleep-15",
                "pluginName": "aws:runShellScript",
            },
        },
    }


def build(service, tag, config):
    repo = NAME + "/" + service
    uri = REGISTRY + "/" + repo + ":" + tag
    console_assets = (
        ["--target", "console", "--build-context", "onboarding=../docs"]
        if service == "console"
        else []
    )
    subprocess.run(
        [
            "docker",
            "build",
            "--platform",
            "linux/arm64",
            "--provenance=false",
            "--build-arg",
            "SERVICE=" + service,
            *console_assets,
            "-t",
            uri,
            ".",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    endpoint = subprocess.check_output(
        ["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"], text=True
    ).strip()
    subprocess.run(
        ["docker", "--host", endpoint, "--config", config, "push", uri],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    digest = ecr.describe_images(repositoryName=repo, imageIds=[{"imageTag": tag}])["imageDetails"][0][
        "imageDigest"
    ]
    return REGISTRY + "/" + repo + "@" + digest


def permissions(service, clusters_by_name, private_connection=None):
    statements = []
    env = {"TABLE": TABLE, "TARGETS": json.dumps(targets())}

    def access(name, read=(), write=()):
        if private_connection:
            env["EXTERNAL" if name == MAIN else "INTERNAL"] = private_connection["endpoint"]
            return
        arn = clusters_by_name[name]["ClusterArn"]
        env["EXTERNAL" if name == MAIN else "INTERNAL"] = kafka.get_bootstrap_brokers(ClusterArn=arn)[
            "BootstrapBrokerStringSaslIam"
        ]
        actions = ["kafka-cluster:Connect"]
        if write:
            actions.append("kafka-cluster:WriteDataIdempotently")
        statements.append(allow(actions, arn))
        for topics, action in [(read, "ReadData"), (write, "WriteData")]:
            if topics:
                statements.append(
                    allow(
                        ["kafka-cluster:DescribeTopic", "kafka-cluster:" + action],
                        [arn.replace(":cluster/", ":topic/") + "/" + topic for topic in topics],
                    )
                )
        if read:
            statements.append(
                allow(
                    ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"],
                    arn.replace(":cluster/", ":group/") + "/atlas-pilot-" + service,
                )
            )

    def database(actions, keys):
        statement = allow(["dynamodb:" + action for action in actions], table_arn)
        statement["Condition"] = {"ForAllValues:StringLike": {"dynamodb:LeadingKeys": keys}}
        statements.append(statement)

    if service == "console":
        access(MAIN, [OBSERVED], [COMMAND])
        database(["GetItem", "PutItem", "Query"], ["JOB", "RUN#*", "HISTORY", "DRAFT#*"])
        statements.append(
            allow(
                [
                    "ssmmessages:" + a + "Channel"
                    for a in ("OpenControl", "OpenData", "CreateControl", "CreateData")
                ],
                "*",
            )
        )
    elif service == "connector":
        access(MAIN, [COMMAND], [OBSERVED])
        access(INTERNAL, write=WORK.values())
        database(["GetItem"], ["JOB"])
        database(["PutItem"], ["RUN#*"])
    elif service == "observer":
        access(MAIN, write=[OBSERVED])
        database(["GetItem", "Query", "PutItem"], ["NATIVE#*"])
        statements.append(
            allow(["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility"], queue_id)
        )
        env["QUEUE"] = sqs.get_queue_url(QueueName=QUEUE)["QueueUrl"]
    else:
        access(INTERNAL, read=[WORK[service]])
        access(MAIN, write=[OBSERVED])
        database(["GetItem"], ["JOB"])
        database(["GetItem", "PutItem"], ["ATTEMPT#*", "NATIVE#*", "RUN#*"])
        if service == "batch":
            statements.append(
                allow(
                    "batch:SubmitJob",
                    [queue_arn, definition, f"arn:aws:batch:{REGION}:{ACCOUNT}:job/*"],
                )
            )
        elif service in functions:
            statements.append(allow("lambda:InvokeFunction", functions[service]))
        elif service == "glue":
            statements.append(allow("glue:StartJobRun", glue_arn))
        elif service == "ecs":
            task = allow("ecs:RunTask", test_task)
            task["Condition"] = {"ArnEquals": {"ecs:cluster": cluster_arn}}
            execution = allow("iam:PassRole", task_role("execution"))
            execution["Condition"] = {
                "StringEquals": {"iam:PassedToService": "ecs-tasks.amazonaws.com"}
            }
            statements.extend([task, execution])
        elif service == "ec2-ssm":
            statements.append(
                allow(
                    "ssm:SendCommand",
                    [instance_arn, f"arn:aws:ssm:{REGION}::document/AWS-RunShellScript"],
                )
            )
    return role(service, statements), env


def deploy(service, image, bootstrap=False):
    family = NAME + "-" + service
    connection = registered_connection()
    current = {} if connection else clusters()
    while (
        not connection
        and (service == "connector" or service in WORK)
        and current[INTERNAL]["State"] == "CREATING"
    ):
        time.sleep(30)
        current = clusters()
    arn, env = permissions(service, current, connection)
    container = {
        "name": service,
        "image": image,
        "essential": True,
        "environment": [{"name": k, "value": v} for k, v in env.items()],
        "logConfiguration": {
            "logDriver": "awslogs",
            "options": {
                "awslogs-group": group,
                "awslogs-region": REGION,
                "awslogs-stream-prefix": "ecs",
            },
        },
    }
    if connection:
        container_settings(container, service, connection)
    task = ecs.register_task_definition(
        family=family,
        networkMode="awsvpc",
        requiresCompatibilities=["FARGATE"],
        cpu="256",
        memory="512",
        executionRoleArn=task_role("execution"),
        taskRoleArn=arn,
        runtimePlatform={"cpuArchitecture": "ARM64", "operatingSystemFamily": "LINUX"},
        containerDefinitions=[container],
    )
    revision = task["taskDefinition"]["taskDefinitionArn"]
    options = dict(
        cluster=CLUSTER,
        taskDefinition=revision,
        desiredCount=0 if bootstrap else 1,
        enableExecuteCommand=service == "console",
        deploymentConfiguration={
            "deploymentCircuitBreaker": {"enable": True, "rollback": True},
            "maximumPercent": 100 if service == "observer" else 200,
            "minimumHealthyPercent": 0 if service == "observer" else 100,
        },
        networkConfiguration={
            "awsvpcConfiguration": {
                "subnets": SUBNETS,
                "securityGroups": [GROUP],
                "assignPublicIp": "ENABLED",
            }
        },
    )
    existing = ecs.describe_services(cluster=CLUSTER, services=[family])["services"]
    if existing and existing[0]["status"] == "ACTIVE":
        if bootstrap:
            return
        # Retain the console's dedicated ingress group and any operator scaling.
        options.pop("networkConfiguration")
        options.pop("desiredCount")
        ecs.update_service(service=family, **options)
    else:
        ecs.create_service(serviceName=family, launchType="FARGATE", **options)
    print("Deployed", revision, flush=True)


def bootstrap():
    """Prepare inactive service slots. Only the Actions release starts containers."""
    connection = registered_connection()
    current = {} if connection else clusters()
    for service in EXTRA:
        repository = NAME + "/" + service
        try:
            ecr.create_repository(
                repositoryName=repository, imageTagMutability="IMMUTABLE", tags=tag_list
            )
        except ecr.exceptions.RepositoryAlreadyExistsException:
            pass
        family = NAME + "-" + service
        existing = ecs.describe_services(cluster=CLUSTER, services=[family])["services"]
        if existing and existing[0]["status"] == "ACTIVE":
            permissions(service, current, connection)
        else:
            deploy(service, REGISTRY + "/" + repository + ":bootstrap", bootstrap=True)
    permissions("connector", current, connection)
    configure_events(sqs.get_queue_url(QueueName=QUEUE)["QueueUrl"])


def main(services):
    if not services or not set(services).issubset(SERVICES):
        raise SystemExit("Specify services from " + ", ".join(SERVICES))
    os.chdir(Path(__file__).resolve().parents[1])
    with tempfile.TemporaryDirectory() as config:
        token = ecr.get_authorization_token()["authorizationData"][0]["authorizationToken"]
        password = base64.b64decode(token).split(b":", 1)[1]
        subprocess.run(
            ["docker", "--config", config, "login", "--username", "AWS", "--password-stdin", REGISTRY],
            input=password,
            check=True,
        )
        tag = str(time.time_ns())
        for service in services:
            deploy(service, build(service, tag, config))


if __name__ == "__main__":
    if sys.argv[1:] == ["--bootstrap-adapters"]:
        bootstrap()
    else:
        main(sys.argv[1:])
