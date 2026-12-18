"""Build an approved AWS binding and restrict its assumed-role session."""

import json
import re

from .contracts import ROUTES, SAFE


def binding(handoff, atlas_account):
    mode = ROUTES[handoff["jobType"]]
    account = handoff["accountId"]
    region = handoff["region"]
    ref = handoff["targetRef"]
    version = handoff["targetVersion"]
    if not re.fullmatch(r"\d{12}", account) or not re.fullmatch(r"[a-z0-9-]+", region):
        raise ValueError("Invalid AWS account or region.")
    for name in ("tenantId", "applicationId", "nodeId", "targetRef"):
        if not SAFE.fullmatch(handoff[name]):
            raise ValueError("Invalid " + name)
    if type(version) is not int or not 1 <= version <= 1000000 or ref.startswith("mumbai-"):
        raise ValueError("Invalid external target reference or version.")
    source = f"arn:aws:iam::{atlas_account}:role/atlas-pilot-{mode}"
    if handoff["atlasSourceRoleArn"] != source:
        raise ValueError("Use the Atlas role for the selected job type.")
    role = handoff["targetRoleArn"]
    if not role.startswith(f"arn:aws:iam::{account}:role/") or "*" in role or "?" in role:
        raise ValueError("Use an exact IAM role ARN in the target account.")
    target = handoff["target"]

    def arn(service, field, resource, revision=False):
        value = target[field]
        prefix = f"arn:aws:{service}:{region}:{account}:{resource}"
        if (
            not isinstance(value, str)
            or not value.startswith(prefix)
            or "*" in value
            or "?" in value
        ):
            raise ValueError(field + " must identify an exact resource in the target AWS scope.")
        if revision and not re.search(r":[1-9][0-9]*$", value):
            raise ValueError(field + " requires a pinned revision.")
        return value

    if mode == "batch":
        resource = arn("batch", "jobQueueArn", "job-queue/")
        config = {
            "jobDefinitionArn": arn("batch", "jobDefinitionArn", "job-definition/", True),
            "computeEnvironmentArn": arn("batch", "computeEnvironmentArn", "compute-environment/"),
        }
    elif mode == "ec2-ssm":
        resource = arn("ec2", "instanceArn", "instance/")
        document = target["documentArn"]
        if (
            not document.startswith(
                (f"arn:aws:ssm:{region}:{account}:document/", f"arn:aws:ssm:{region}::document/")
            )
            or "*" in document
            or "?" in document
        ):
            raise ValueError("Use an exact SSM document ARN in the target region.")
        config = {
            "documentArn": document,
            "documentName": document.split("/")[-1],
            "documentVersion": target["documentVersion"],
            "pluginName": target["pluginName"],
            "documentParameters": target.get("documentParameters", {}),
        }
        if not str(config["documentVersion"]).isdigit():
            raise ValueError("Use a pinned SSM document version.")
    elif mode in {"lambda-sync", "lambda-async"}:
        resource = arn("lambda", "functionArn", "function:")
        config = {
            "invocationType": "RequestResponse" if mode == "lambda-sync" else "Event",
            "payload": target.get("payload", {}),
            "requireAttemptEcho": target.get("requireAttemptEcho", False),
        }
    elif mode == "glue":
        resource = arn("glue", "jobArn", "job/")
        config = {"jobName": resource.split("/")[-1], "arguments": target.get("arguments", {})}
    else:
        resource = arn("ecs", "taskDefinitionArn", "task-definition/", True)
        config = {
            "clusterArn": arn("ecs", "clusterArn", "cluster/"),
            "subnets": target["subnets"],
            "securityGroups": target["securityGroups"],
            "requiredContainers": target["requiredContainers"],
            "passRoleArns": target["passRoleArns"],
            "assignPublicIp": target.get("assignPublicIp", "DISABLED"),
        }
        if not config["requiredContainers"]:
            raise ValueError("Specify required ECS containers.")
        if any(
            not role_arn.startswith(f"arn:aws:iam::{account}:role/")
            or "*" in role_arn
            or "?" in role_arn
            for role_arn in config["passRoleArns"]
        ):
            raise ValueError("Use exact ECS execution and task role ARNs in the target account.")
        if "capacityProviderStrategy" in target:
            config["capacityProviderStrategy"] = target["capacityProviderStrategy"]
        else:
            config["launchType"] = target.get("launchType", "FARGATE")
    aws = {
        "accountId": account,
        "region": region,
        "roleArn": role,
        "atlasSourceRoleArn": source,
        "credentialRef": "sts-assume-role",
        "externalIdRef": f"/atlas/pilot/targets/{ref}/{version}/external-id",
        "resourceArn": resource,
        "configuration": config,
    }
    api = {"ec2-ssm": "ssm", "lambda-sync": "lambda", "lambda-async": "lambda"}.get(mode, mode)
    if len(json.dumps({"Version": "2012-10-17", "Statement": permissions(api, aws)})) > 2048:
        raise ValueError("Target session policy exceeds the STS policy size limit.")
    return {
        **{
            key: handoff[key]
            for key in (
                "jobType",
                "tenantId",
                "applicationId",
                "nodeId",
                "targetRef",
                "targetVersion",
            )
        },
        "aws": aws,
        "target": target,
    }


def permissions(service, aws):
    resource = aws["resourceArn"]
    config = aws["configuration"]
    region = aws["region"]

    def allow(action, resources, **conditions):
        return {
            "Effect": "Allow",
            "Action": action,
            "Resource": resources,
            "Condition": {"StringEquals": {"aws:RequestedRegion": region, **conditions}},
        }

    if service == "batch":
        account = aws["accountId"]
        return [
            allow(
                "batch:SubmitJob",
                [resource, config["jobDefinitionArn"], f"arn:aws:batch:{region}:{account}:job/*"],
            ),
            allow(["batch:DescribeJobQueues", "batch:DescribeComputeEnvironments"], "*"),
        ]
    if service == "ssm":
        return [allow("ssm:SendCommand", [resource, config["documentArn"]])]
    if service == "lambda":
        return [allow("lambda:InvokeFunction", resource)]
    if service == "glue":
        return [allow("glue:StartJobRun", resource)]
    if service == "ecs":
        task = allow("ecs:RunTask", resource)
        task["Condition"]["ArnEquals"] = {"ecs:cluster": config["clusterArn"]}
        statements = [task]
        if config["passRoleArns"]:
            statements.append(
                allow(
                    "iam:PassRole",
                    config["passRoleArns"],
                    **{"iam:PassedToService": "ecs-tasks.amazonaws.com"},
                )
            )
        return statements
    raise ValueError("Unsupported AWS service.")


def event_pattern(record):
    aws = record["aws"]
    mode = ROUTES[record["jobType"]]
    config = aws["configuration"]
    resource = aws["resourceArn"]
    if mode == "lambda-sync":
        return None
    if mode == "batch":
        source, kind, detail = (
            "aws.batch",
            ["Batch Job State Change"],
            {
                "jobQueue": [resource],
                "jobDefinition": [config["jobDefinitionArn"]],
            },
        )
    elif mode == "ec2-ssm":
        source, kind, detail = (
            "aws.ssm",
            ["EC2 Command Invocation Status-change Notification"],
            {
                "instance-id": [resource.split("/")[-1]],
                "document-name": [config["documentName"]],
            },
        )
    elif mode == "glue":
        source, kind, detail = (
            "aws.glue",
            ["Glue Job State Change"],
            {"jobName": [config["jobName"]]},
        )
    elif mode == "ecs":
        source, kind, detail = (
            "aws.ecs",
            ["ECS Task State Change"],
            {
                "clusterArn": [config["clusterArn"]],
                "taskDefinitionArn": [resource],
            },
        )
    else:
        source, kind, detail = (
            "lambda",
            [
                "Lambda Function Invocation Result - Success",
                "Lambda Function Invocation Result - Failure",
            ],
            {"requestContext": {"functionArn": [resource, resource + ":$LATEST"]}},
        )
    return {
        "account": [aws["accountId"]],
        "region": [aws["region"]],
        "source": [source],
        "detail-type": kind,
        "detail": detail,
    }
