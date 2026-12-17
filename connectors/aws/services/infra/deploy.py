"""Build & independently roll out any subset of the Mumbai pilot services."""

import base64
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from pilot import (
    ACCOUNT,
    CLUSTER,
    COMMAND,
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
    clusters,
    definition,
    ecr,
    ecs,
    group,
    instance_arn,
    kafka,
    queue_arn,
    queue_id,
    role,
    sqs,
    table_arn,
)


def task_role(service):
    return f"arn:aws:iam::{ACCOUNT}:role/{NAME}-{service}"


def targets():
    common = {"accountId": ACCOUNT, "region": REGION}
    return {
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
    subprocess.run(
        [
            "docker",
            "build",
            "--platform",
            "linux/arm64",
            "--provenance=false",
            "--build-arg",
            "SERVICE=" + service,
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


def permissions(service, clusters_by_name):
    statements = []
    env = {"TABLE": TABLE, "TARGETS": json.dumps(targets())}

    def access(name, read=(), write=()):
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
        else:
            statements.append(
                allow(
                    "ssm:SendCommand",
                    [instance_arn, f"arn:aws:ssm:{REGION}::document/AWS-RunShellScript"],
                )
            )
    return role(service, statements), env


def deploy(service, image):
    family = NAME + "-" + service
    current = clusters()
    while service in ("connector", "batch", "ec2-ssm") and current[INTERNAL]["State"] == "CREATING":
        time.sleep(30)
        current = clusters()
    arn, env = permissions(service, current)
    task = ecs.register_task_definition(
        family=family,
        networkMode="awsvpc",
        requiresCompatibilities=["FARGATE"],
        cpu="256",
        memory="512",
        executionRoleArn=task_role("execution"),
        taskRoleArn=arn,
        runtimePlatform={"cpuArchitecture": "ARM64", "operatingSystemFamily": "LINUX"},
        containerDefinitions=[
            {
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
        ],
    )
    revision = task["taskDefinition"]["taskDefinitionArn"]
    options = dict(
        cluster=CLUSTER,
        taskDefinition=revision,
        desiredCount=1,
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
        # Retain the console's dedicated ingress group and any operator scaling.
        options.pop("networkConfiguration")
        options.pop("desiredCount")
        ecs.update_service(service=family, **options)
    else:
        ecs.create_service(serviceName=family, launchType="FARGATE", **options)
    print("Deployed", revision, flush=True)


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
    main(sys.argv[1:])
