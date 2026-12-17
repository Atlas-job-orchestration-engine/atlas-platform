from shared.dispatch import client, run


def submit(aws, attempt):
    config = aws["configuration"]
    if config["template"] != "sleep-15":
        raise PermissionError("Unexpected SSM template")
    result = client("ssm", aws).send_command(
        InstanceIds=[aws["resourceArn"].split("/")[-1]],
        DocumentName=config["documentName"],
        DocumentVersion=config["documentVersion"],
        Comment="atlas-" + attempt,
        TimeoutSeconds=60,
        Parameters={"commands": ["sleep 15"], "executionTimeout": ["60"]},
    )
    return result["Command"]["CommandId"]


if __name__ == "__main__":
    run("ec2-ssm", submit)
