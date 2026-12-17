import json
import logging
import os

import boto3

from shared.contracts import REGION, TERMINAL, observation, target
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
        probe = next((c for c in detail.get("containers", []) if c["name"] == container), {})
        if detail.get("stopCode") == "UserInitiated":
            return "CANCELLED"
        if detail.get("stopCode") == "EssentialContainerExited" and probe.get("exitCode") == 0:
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
        binding = target(mode)
        if (
            detail["jobQueue"] != binding["resourceArn"]
            or detail["jobDefinition"] != binding["configuration"]["jobDefinitionArn"]
        ):
            raise ValueError("Batch target mismatch")
    elif (event["source"], event["detail-type"]) == (
        "aws.ssm",
        "EC2 Command Invocation Status-change Notification",
    ):
        mode = "ec2-ssm"
        native = detail["command-id"]
        binding = target(mode)
        if (
            detail["instance-id"] != binding["resourceArn"].split("/")[-1]
            or detail["document-name"] != binding["configuration"]["documentName"]
        ):
            raise ValueError("SSM target mismatch")
    elif (event["source"], event["detail-type"]) == ("aws.glue", "Glue Job State Change"):
        mode = "glue"
        binding = target(mode)
        if detail["jobName"] != binding["configuration"]["jobName"]:
            raise ValueError("Glue target mismatch")
        native = detail["jobRunId"]
        raw = detail["state"]
    elif (event["source"], event["detail-type"]) == ("aws.ecs", "ECS Task State Change"):
        mode = "ecs"
        binding = target(mode)
        config = binding["configuration"]
        if (
            detail["clusterArn"] != config["clusterArn"]
            or detail["taskDefinitionArn"] != binding["resourceArn"]
        ):
            raise ValueError("ECS target mismatch")
        native = detail["taskArn"]
        raw = detail["lastStatus"]
        status = ecs_state(detail, config["container"])
    elif event["source"] == "lambda" and event["detail-type"] in (
        "Lambda Function Invocation Result - Success",
        "Lambda Function Invocation Result - Failure",
    ):
        mode = "lambda-async"
        binding = target(mode)
        context = detail["requestContext"]
        if context["functionArn"] not in (binding["resourceArn"], binding["resourceArn"] + ":$LATEST"):
            raise ValueError("Lambda target mismatch")
        native = context["requestId"]
        lookup = "lambda-async/" + detail["requestPayload"]["attemptId"]
        raw = context["condition"]
        status = (
            "SUCCEEDED"
            if (
                event["detail-type"].endswith(" - Success")
                and raw == "Success"
                and not detail["responseContext"].get("functionError")
            )
            else "FAILED"
        )
    else:
        raise ValueError("Unexpected EventBridge event")
    if event["account"] != binding["accountId"] or event["region"] != binding["region"]:
        raise ValueError("Unexpected AWS scope")
    pk = "NATIVE#" + (lookup or native)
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
            cmd, status, "AWS_EVENTBRIDGE", event["id"], len(previous) + 2, native, raw, event["time"]
        )
        if mode == "ecs":
            result["nativeVersion"] = detail["version"]
            if raw == "STOPPED":
                result["evidence"]["exitCode"] = next(
                    (
                        c.get("exitCode")
                        for c in detail.get("containers", [])
                        if c["name"] == config["container"]
                    ),
                    None,
                )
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
