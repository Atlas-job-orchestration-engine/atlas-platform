from shared.dispatch import client, run


def submit(aws, attempt):
    config = aws["configuration"]
    if aws.get("credentialRef") == "sts-assume-role":
        document = config["documentArn"]
        parameters = config["documentParameters"]
    else:
        if config["template"] != "sleep-15":
            raise PermissionError("Unexpected SSM template")
        document = config["documentName"]
        parameters = {"commands": ["sleep 15"], "executionTimeout": ["60"]}
    result = client("ssm", aws, attempt).send_command(
        InstanceIds=[aws["resourceArn"].split("/")[-1]],
        DocumentName=document,
        DocumentVersion=config["documentVersion"],
        Comment="atlas-" + attempt,
        TimeoutSeconds=60,
        Parameters=parameters,
    )
    return result["Command"]["CommandId"]


if __name__ == "__main__":
    run("ec2-ssm", submit)
