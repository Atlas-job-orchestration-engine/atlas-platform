import logging

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from .contracts import (
    expired,
    internal,
    job_id,
    observation,
    validate_command,
    validate_job,
)
from .runtime import consume, get, publish, put, trace


def client(service, aws):
    # Each ECS service is assigned its own task role. Only role references live in the registry.
    identity = boto3.client("sts", region_name=aws["region"]).get_caller_identity()
    expected = aws["roleArn"].split("/")[-1]
    if identity["Account"] != aws["accountId"] or identity["Arn"].split("/")[-2] != expected:
        raise PermissionError("ROLE_MISMATCH")
    return boto3.client(
        service, region_name=aws["region"], config=Config(retries={"total_max_attempts": 1})
    )


def dispatch(mode, submit, cmd, message_key):
    try:
        if validate_command(cmd, message_key) != mode:
            raise ValueError("Wrong adapter")
    except (ValueError, KeyError, TypeError, AttributeError):
        logging.warning("Rejected invalid internal command")
        return
    pk = "ATTEMPT#" + cmd["attemptId"]
    if not put(pk, "CLAIM", cmd):
        if get(pk, "CLAIM") != cmd:
            logging.error("Conflicting replay of attempt %s", cmd["attemptId"])
            return
        result = get(pk, "RESULT")
        if not result:
            trace(cmd, mode, "Submission uncertain. Reconcile the original attempt.")
            publish(cmd, observation(cmd, "UNKNOWN", "AWS_ADAPTER", "INCOMPLETE_DISPATCH", 1))
            return
    else:
        trace(cmd, mode, "Adapter received command", topic=internal(mode))
        job = get("JOB", job_id(cmd))
        if not job or validate_job(job) != mode:
            result = observation(cmd, "FAILED", "AWS_ADAPTER", "JOB_NOT_FOUND", 1)
        elif expired(cmd):
            result = observation(cmd, "FAILED", "AWS_ADAPTER", "DEADLINE_EXPIRED", 1)
        else:
            trace(cmd, mode, "DynamoDB target loaded. Submitting to AWS")
            try:
                native = submit(job["aws"], cmd["attemptId"])
                result = observation(cmd, "SUBMITTED", "AWS_ADAPTER", native, 1, native, "SUBMITTED")
            except PermissionError:
                result = observation(cmd, "FAILED", "AWS_ADAPTER", "ROLE_MISMATCH", 1)
            except (ClientError, BotoCoreError, KeyError) as error:
                logging.exception("Native submission failed")
                code = type(error).__name__
                status = "UNKNOWN"
                if isinstance(error, ClientError):
                    code = error.response["Error"]["Code"]
                    if error.response["ResponseMetadata"]["HTTPStatusCode"] < 500:
                        status = "FAILED"
                result = observation(cmd, status, "AWS_ADAPTER", code, 1)
        put(pk, "RESULT", result)
    if not get(pk, "PUBLISHED"):
        publish(cmd, result)
        put(pk, "PUBLISHED", True)
        trace(
            cmd,
            mode,
            "Submission result: " + result["executionStatus"],
            nativeId=result["nativeExecutionId"],
        )
    if result["executionStatus"] == "SUBMITTED":
        put("NATIVE#" + result["nativeExecutionId"], "REQUEST", cmd)


def run(mode, submit):
    consume("INTERNAL", internal(mode), mode, lambda cmd, k: dispatch(mode, submit, cmd, k))
