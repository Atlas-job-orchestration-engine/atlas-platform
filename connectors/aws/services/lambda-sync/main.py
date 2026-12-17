"""Synchronous invocation returns the terminal outcome with the function response."""

import json

from shared.dispatch import Completion, client, run


def submit(aws, attempt):
    result = client("lambda", aws).invoke(
        FunctionName=aws["resourceArn"],
        InvocationType="RequestResponse",
        Payload=json.dumps({"attemptId": attempt}).encode(),
    )
    request_id = result["ResponseMetadata"]["RequestId"]
    if result["StatusCode"] != 200 or result.get("FunctionError"):
        return Completion(request_id, "FAILED", result.get("FunctionError", "InvocationError"))
    try:
        body = json.load(result["Payload"])
    except (ValueError, UnicodeError):
        body = None
    if (
        not isinstance(body, dict)
        or body.get("attemptId") != attempt
        or body.get("requestId") != request_id
    ):
        return Completion(request_id, "FAILED", "INVALID_RESPONSE")
    return Completion(request_id, "SUCCEEDED", "Success")


if __name__ == "__main__":
    run("lambda-sync", submit)
