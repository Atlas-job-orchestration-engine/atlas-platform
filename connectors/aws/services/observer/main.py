import json
import logging
import os

import boto3
from shared.contracts import REGION, TERMINAL, observation, target
from shared.runtime import get, publish, put, rows

STATES = {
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


def forward(event):
    detail = event["detail"]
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
    else:
        raise ValueError("Unexpected EventBridge event")
    if event["account"] != binding["accountId"] or event["region"] != binding["region"]:
        raise ValueError("Unexpected AWS scope")
    pk = "NATIVE#" + native
    cmd = get(pk, "REQUEST")
    if not cmd:
        return False  # SQS retries events that arrived before the adapter saved the receipt.
    if cmd["route"]["workerId"] != "aws-" + mode:
        raise ValueError("Adapter binding mismatch")
    if mode == "batch" and detail["jobName"] != "atlas-" + cmd["attemptId"]:
        raise ValueError("Batch attempt mismatch")
    sk = "EVENT#" + event["id"]
    if get(pk, "SENT#" + event["id"]):
        return True
    result = get(pk, sk)
    if not result:
        previous = [body for _, body in rows(pk, "EVENT#")]
        if any(item["executionStatus"] in TERMINAL for item in previous):
            return True
        raw = detail["status"]
        status = STATES[mode][raw]
        result = observation(
            cmd, status, "AWS_EVENTBRIDGE", event["id"], len(previous) + 2, native, raw, event["time"]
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
