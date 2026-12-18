"""Lambda destinations deliver completion through EventBridge."""

import json

from shared.dispatch import client, run


def submit(aws, attempt):
    result = client("lambda", aws, attempt).invoke(
        FunctionName=aws["resourceArn"],
        InvocationType="Event",
        Payload=json.dumps(
            {**aws.get("configuration", {}).get("payload", {}), "attemptId": attempt}
        ).encode(),
    )
    if result["StatusCode"] != 202:
        raise ValueError("Lambda did not acknowledge async submission")
    return result["ResponseMetadata"]["RequestId"]


if __name__ == "__main__":
    run("lambda-async", submit)
