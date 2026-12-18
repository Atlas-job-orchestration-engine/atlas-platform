import json
import logging
import os

import boto3

from shared.contracts import REGION, TERMINAL, native_partition, observation, target
from shared.runtime import get, publish, put, rows

STATES = {
    "glue": {
        "SUCCEEDED": "SUCCEEDED",
        "FAILED": "FAILED",
        "TIMEOUT": "TIMED_OUT",
        "STOPPED": "CANCELLED",
        "ERROR": "FAILED",
        "EXPIRED": "TIMED_OUT",
    },
    "batch": {
        "SUBMITTED": "SUBMITTED",
        "PENDING": "QUEUED",
        "RUNNABLE": "QUEUED",
        "STARTING": "QUEUED",
        "RUNNING": "RUNNING",
        "SUCCEEDED": "SUCCEEDED",
        "FAILED": "FAILED",
    },
    "ec2-ssm": {
        "Pending": "QUEUED",
        "InProgress": "RUNNING",
        "Success": "SUCCEEDED",
        "Failed": "FAILED",
        "TimedOut": "TIMED_OUT",
        "Cancelled": "CANCELLED",
        "Cancelling": "RUNNING",
        "Delayed": "QUEUED",
    },
}


def ecs_state(detail, container):
    raw = detail["lastStatus"]
    if raw == "STOPPED":
        required = [container] if isinstance(container, str) else container
        exits = {c["name"]: c.get("exitCode") for c in detail.get("containers", [])}
        if detail.get("stopCode") == "UserInitiated":
            return "CANCELLED"
        if detail.get("stopCode") == "EssentialContainerExited" and all(
            exits.get(name) == 0 for name in required
        ):
            return "SUCCEEDED"
        return "FAILED"
    if raw in ("PROVISIONING", "PENDING", "ACTIVATING"):
        return "QUEUED"
    if raw in ("RUNNING", "DEACTIVATING", "STOPPING", "DEPROVISIONING"):
        return "RUNNING"
    raise ValueError("Unexpected task state")


def forward(event):
    detail = event["detail"]
    status = lookup = None
    raw = detail.get("status")
    if (event["source"], event["detail-type"]) == ("aws.batch", "Batch Job State Change"):
        mode = "batch"
        native = detail["jobId"]
    elif (event["source"], event["detail-type"]) == (
        "aws.ssm",
        "EC2 Command Invocation Status-change Notification",
    ):
        mode = "ec2-ssm"
        native = detail["command-id"]
    elif (event["source"], event["detail-type"]) == ("aws.glue", "Glue Job State Change"):
        mode = "glue"
        native = detail["jobRunId"]
        raw = detail["state"]
    elif (event["source"], event["detail-type"]) == ("aws.ecs", "ECS Task State Change"):
        mode = "ecs"
        native = detail["taskArn"]
        raw = detail["lastStatus"]
    elif event["source"] == "lambda" and event["detail-type"] in (
        "Lambda Function Invocation Result - Success",
        "Lambda Function Invocation Result - Failure",
    ):
        mode = "lambda-async"
        context = detail["requestContext"]
        native = context["requestId"]
        lookup = "lambda-async/" + detail["requestPayload"]["attemptId"]
        raw = context["condition"]
        status = (
            "SUCCEEDED"
            if event["detail-type"].endswith(" - Success")
            and raw == "Success"
            and not detail["responseContext"].get("functionError")
            else "FAILED"
        )
    else:
        raise ValueError("Unexpected EventBridge event")

    account, region = event["account"], event["region"]
    if not account.isdigit():
        raise ValueError("Unexpected AWS account")
    pk = native_partition(mode, account, region, lookup or native)
    binding = get(pk, "BINDING") if pk.startswith(f"NATIVE#{account}#{region}#") else target(mode)
    if not binding:
        return False  # The remote receipt may not have arrived yet.
    if (account, region) != (binding["accountId"], binding["region"]):
        raise ValueError("Unexpected AWS scope")
    config = binding["configuration"]
    if mode == "batch" and (
        detail["jobQueue"] != binding["resourceArn"]
        or detail["jobDefinition"] != config["jobDefinitionArn"]
    ):
        raise ValueError("Batch target mismatch")
    if mode == "ec2-ssm" and (
        detail["instance-id"] != binding["resourceArn"].split("/")[-1]
        or detail["document-name"] != config["documentName"]
    ):
        raise ValueError("SSM target mismatch")
    if mode == "glue" and detail["jobName"] != config["jobName"]:
        raise ValueError("Glue target mismatch")
    if mode == "ecs":
        if (
            detail["clusterArn"] != config["clusterArn"]
            or detail["taskDefinitionArn"] != binding["resourceArn"]
        ):
            raise ValueError("ECS target mismatch")
        status = ecs_state(detail, config.get("requiredContainers") or config["container"])
    if mode == "lambda-async" and context["functionArn"] not in (
        binding["resourceArn"],
        binding["resourceArn"] + ":$LATEST",
    ):
        raise ValueError("Lambda target mismatch")
    cmd = get(pk, "REQUEST")
    if not cmd:
        return False  # SQS retries events that arrived before the adapter saved the receipt.
    if cmd["route"]["workerId"] != "aws-" + mode:
        raise ValueError("Adapter binding mismatch")
    if mode == "batch" and detail["jobName"] != "atlas-" + cmd["attemptId"]:
        raise ValueError("Batch attempt mismatch")
    if mode == "ecs" and detail["startedBy"] != cmd["attemptId"]:
        raise ValueError("ECS attempt mismatch")
    if mode == "lambda-async" and detail["requestPayload"]["attemptId"] != cmd["attemptId"]:
        raise ValueError("Lambda attempt mismatch")
    sk = "EVENT#" + event["id"]
    if get(pk, "SENT#" + event["id"]):
        return True
    result = get(pk, sk)
    if not result:
        previous = [body for _, body in rows(pk, "EVENT#")]
        if any(item["executionStatus"] in TERMINAL for item in previous):
            return True
        status = status or STATES[mode][raw]
        if mode == "ecs" and any(
            item.get("nativeVersion", 0) >= detail["version"] for item in previous
        ):
            return True
        result = observation(
            cmd,
            status,
            "AWS_EVENTBRIDGE",
            event["id"],
            len(previous) + 2,
            native,
            raw,
            event["time"],
        )
        if mode == "ecs":
            result["nativeVersion"] = detail["version"]
            if raw == "STOPPED":
                exits = {c["name"]: c.get("exitCode") for c in detail.get("containers", [])}
                if "requiredContainers" in config:
                    result["evidence"]["exitCodes"] = {
                        name: exits.get(name) for name in config["requiredContainers"]
                    }
                else:
                    result["evidence"]["exitCode"] = exits.get(config["container"])
        if not put(pk, sk, result):
            result = get(pk, sk)
    publish(cmd, result)
    put(pk, "SENT#" + event["id"], True)
    print(native, result["nativeStatus"], result["eventId"], flush=True)
    return True


def main():
    queue = boto3.client("sqs", region_name=REGION)
    url = os.environ["QUEUE"]
    while True:
        messages = queue.receive_message(QueueUrl=url, WaitTimeSeconds=20, MaxNumberOfMessages=5)
        for message in messages.get("Messages", []):
            receipt = message["ReceiptHandle"]
            try:
                if forward(json.loads(message["Body"])):
                    queue.delete_message(QueueUrl=url, ReceiptHandle=receipt)
                else:
                    queue.change_message_visibility(
                        QueueUrl=url, ReceiptHandle=receipt, VisibilityTimeout=5
                    )
            except Exception:
                logging.exception("Event delivery deferred to SQS retry")


if __name__ == "__main__":
    main()
