"""Small, isolated native workloads for Mumbai adapter tests."""

import io
import time
import zipfile
from pathlib import Path

from pilot import (
    ACCOUNT,
    NAME,
    REGION,
    allow,
    ecs,
    functions,
    glue_name,
    group,
    logs,
    role,
    session,
    tag_list,
    tags,
    test_family,
    test_task,
)

ROOT = Path(__file__).parent / "fixtures"


def setup_lambda():
    api = session.client("lambda")
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, mode="w") as output:
        output.write(ROOT / "handler.py", "handler.py")
    bus = f"arn:aws:events:{REGION}:{ACCOUNT}:event-bus/default"
    for mode, arn in functions.items():
        name = arn.split(":")[-1]
        log_group = "/aws/lambda/" + name
        try:
            logs.create_log_group(logGroupName=log_group, tags=tags)
        except logs.exceptions.ResourceAlreadyExistsException:
            pass
        logs.put_retention_policy(logGroupName=log_group, retentionInDays=14)
        permissions = [
            allow(
                ["logs:CreateLogStream", "logs:PutLogEvents"],
                f"arn:aws:logs:{REGION}:{ACCOUNT}:log-group:{log_group}:*",
            )
        ]
        if mode == "lambda-async":
            permissions.append(allow("events:PutEvents", bus))
        identity = role("test-" + mode, permissions, "lambda")
        try:
            fn = api.get_function(FunctionName=name)
            if (
                fn["Configuration"]["Role"] != identity
                or not tags.items() <= fn.get("Tags", {}).items()
            ):
                raise RuntimeError("Unrecognized Lambda fixture")
        except api.exceptions.ResourceNotFoundException:
            for i in range(12):
                try:
                    api.create_function(
                        FunctionName=name,
                        Role=identity,
                        Handler="handler.run",
                        Code={"ZipFile": archive.getvalue()},
                        Runtime="python3.12",
                        Timeout=15,
                        Architectures=["arm64"],
                        MemorySize=128,
                        Tags=tags,
                    )
                    break
                except api.exceptions.InvalidParameterValueException as exc:
                    if "cannot be assumed" not in str(exc) or i == 11:
                        raise
                    time.sleep(5)
        api.get_waiter("function_active_v2").wait(FunctionName=name)
        if mode == "lambda-async":
            api.put_function_event_invoke_config(
                FunctionName=name,
                MaximumRetryAttempts=0,
                MaximumEventAgeInSeconds=120,
                DestinationConfig={
                    "OnSuccess": {"Destination": bus},
                    "OnFailure": {"Destination": bus},
                },
            )
        print("Lambda fixture ready", name, flush=True)


def setup_glue():
    bucket = NAME + "-fixtures-" + ACCOUNT
    key = "glue/test.py"
    s3 = session.client("s3")
    try:
        s3.head_bucket(Bucket=bucket, ExpectedBucketOwner=ACCOUNT)
    except s3.exceptions.ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        s3.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": REGION})
    s3.put_public_access_block(
        Bucket=bucket,
        PublicAccessBlockConfiguration={
            "BlockPublicAcls": True,
            "IgnorePublicAcls": True,
            "BlockPublicPolicy": True,
            "RestrictPublicBuckets": True,
        },
    )
    s3.put_bucket_tagging(Bucket=bucket, Tagging={"TagSet": tag_list})
    s3.put_object(Bucket=bucket, Key=key, Body=(ROOT / "glue.py").read_bytes())
    arn = "arn:aws:s3:::" + bucket
    identity = role(
        "test-glue",
        [
            allow("s3:GetObject", arn + "/" + key),
            allow(["s3:GetBucketLocation", "s3:ListBucket"], arn),
            allow(
                ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
                f"arn:aws:logs:{REGION}:{ACCOUNT}:log-group:/aws-glue/python-jobs/*",
            ),
        ],
        "glue",
    )
    glue = session.client("glue")
    try:
        job = glue.get_job(JobName=glue_name)["Job"]
        if job["Role"] != identity or job["Command"]["ScriptLocation"] != "s3://" + bucket + "/" + key:
            raise RuntimeError("Unexpected Glue job")
    except glue.exceptions.EntityNotFoundException:
        glue.create_job(
            Name=glue_name,
            Role=identity,
            MaxRetries=0,
            MaxCapacity=0.0625,
            Timeout=5,
            ExecutionProperty={"MaxConcurrentRuns": 2},
            Command={
                "Name": "pythonshell",
                "PythonVersion": "3.9",
                "ScriptLocation": "s3://" + bucket + "/" + key,
            },
            DefaultArguments={"--library-set": "none"},
            Tags=tags,
        )
    print("Glue fixture ready", glue_name, flush=True)


def setup_task():
    task_tags = [{"key": k, "value": v} for k, v in tags.items()]
    execution = f"arn:aws:iam::{ACCOUNT}:role/{NAME}-execution"
    if not ecs.list_task_definitions(familyPrefix=test_family)["taskDefinitionArns"]:
        ecs.register_task_definition(
            family=test_family,
            networkMode="awsvpc",
            requiresCompatibilities=["FARGATE"],
            cpu="256",
            memory="512",
            executionRoleArn=execution,
            tags=task_tags,
            containerDefinitions=[
                {
                    "name": "probe",
                    "image": "public.ecr.aws/docker/library/busybox:1.37",
                    "essential": True,
                    "command": ["sh", "-c", "echo Atlas ECS fixture && sleep 12"],
                    "logConfiguration": {
                        "logDriver": "awslogs",
                        "options": {
                            "awslogs-group": group,
                            "awslogs-region": REGION,
                            "awslogs-stream-prefix": "ecs-test",
                        },
                    },
                }
            ],
        )
    task = ecs.describe_task_definition(taskDefinition=test_task, include=["TAGS"])
    if (
        not all(t in task["tags"] for t in task_tags)
        or task["taskDefinition"]["executionRoleArn"] != execution
    ):
        raise RuntimeError("Unexpected ECS task")
    print("ECS fixture ready", test_task, flush=True)


if __name__ == "__main__":
    setup_task()
    setup_lambda()
    setup_glue()
