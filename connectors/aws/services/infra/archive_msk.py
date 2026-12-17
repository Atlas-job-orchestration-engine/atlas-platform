"""Launch a scoped ECS inventory or archival task before retiring the two MSK clusters."""

import argparse
import base64
import json
import time
import zlib
from pathlib import Path

from pilot import (
    ACCOUNT,
    CLUSTER,
    GROUP,
    INTERNAL,
    MAIN,
    NAME,
    REGION,
    SUBNETS,
    allow,
    clusters,
    ecs,
    kafka,
    role,
    session,
)

BUCKET = f"{NAME}-kafka-archive-{ACCOUNT}"
ROLE = "msk-archive"
PREFIX = "msk-retirement"
s3 = session.client("s3")


def archive(mode):
    try:
        s3.head_bucket(Bucket=BUCKET, ExpectedBucketOwner=ACCOUNT)
    except s3.exceptions.ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        s3.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION})
    s3.put_public_access_block(
        Bucket=BUCKET,
        PublicAccessBlockConfiguration={
            key: True
            for key in (
                "BlockPublicAcls",
                "IgnorePublicAcls",
                "BlockPublicPolicy",
                "RestrictPublicBuckets",
            )
        },
    )
    iam_rules = [
        allow(["s3:PutObject", "s3:AbortMultipartUpload"], f"arn:aws:s3:::{BUCKET}/{PREFIX}/*")
    ]
    prefix = f"{PREFIX}/{int(time.time())}"
    env = {"ATL_ARCHIVE_BUCKET": BUCKET, "ATL_ARCHIVE_PREFIX": prefix, "ATL_ARCHIVE_MODE": mode}
    topology = {}
    active = clusters()
    for namespace, name in (("EXTERNAL", MAIN), ("INTERNAL", INTERNAL)):
        arn = active[name]["ClusterArn"]
        env[namespace] = kafka.get_bootstrap_brokers(ClusterArn=arn)["BootstrapBrokerStringSaslIam"]
        topology[namespace] = sorted(
            t["TopicName"]
            for t in kafka.list_topics(ClusterArn=arn)["Topics"]
            if not t["TopicName"].startswith("__")
        )
        iam_rules.extend(
            [
                allow(["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"], arn),
                allow(
                    ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"],
                    arn.replace(":cluster/", ":topic/") + "/*",
                ),
                allow(
                    ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"],
                    arn.replace(":cluster/", ":group/") + "/*",
                ),
            ]
        )
    env["ATL_ARCHIVE_TOPICS"] = json.dumps(topology)
    task_role = role(ROLE, iam_rules)
    console = ecs.describe_services(cluster=CLUSTER, services=[NAME + "-console"])["services"][0]
    source = ecs.describe_task_definition(taskDefinition=console["taskDefinition"])["taskDefinition"]
    image = source["containerDefinitions"][0]["image"]
    code = Path(__file__).with_name("kraft").joinpath("archive_worker.py").read_bytes()
    payload = base64.b64encode(zlib.compress(code)).decode()
    command = [
        "python",
        "-c",
        "import base64,zlib;exec(zlib.decompress(base64.b64decode(" + repr(payload) + ")))",
    ]
    family = ecs.register_task_definition(
        family=NAME + "-" + ROLE,
        networkMode="awsvpc",
        requiresCompatibilities=["FARGATE"],
        cpu="256",
        memory="512",
        executionRoleArn=source["executionRoleArn"],
        taskRoleArn=task_role,
        runtimePlatform={"cpuArchitecture": "ARM64", "operatingSystemFamily": "LINUX"},
        containerDefinitions=[
            {
                "name": "archive",
                "image": image,
                "essential": True,
                "command": command,
                "environment": [{"name": k, "value": v} for k, v in env.items()],
                "logConfiguration": source["containerDefinitions"][0]["logConfiguration"],
            }
        ],
    )["taskDefinition"]["taskDefinitionArn"]
    result = ecs.run_task(
        cluster=CLUSTER,
        taskDefinition=family,
        launchType="FARGATE",
        count=1,
        networkConfiguration={
            "awsvpcConfiguration": {
                "subnets": SUBNETS,
                "securityGroups": [GROUP],
                "assignPublicIp": "ENABLED",
            }
        },
    )
    if result["failures"]:
        raise RuntimeError(result["failures"])
    task = result["tasks"][0]["taskArn"]
    print(task, f"s3://{BUCKET}/{prefix}/", flush=True)
    ecs.get_waiter("tasks_stopped").wait(
        cluster=CLUSTER, tasks=[task], WaiterConfig={"Delay": 8, "MaxAttempts": 65}
    )
    result = ecs.describe_tasks(cluster=CLUSTER, tasks=[task])["tasks"][0]["containers"][0]
    if result.get("exitCode") != 0:
        raise RuntimeError(f"Archive task stopped: {result.get('reason', 'see CloudWatch')}")
    manifest = json.loads(s3.get_object(Bucket=BUCKET, Key=prefix + "/offsets.json")["Body"].read())
    print(json.dumps(manifest), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("inventory", "export"))
    archive(parser.parse_args().mode)
