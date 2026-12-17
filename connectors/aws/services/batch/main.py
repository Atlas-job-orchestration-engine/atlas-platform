from shared.dispatch import client, run


def submit(aws, attempt):
    result = client("batch", aws).submit_job(
        jobName="atlas-" + attempt,
        jobDefinition=aws["configuration"]["jobDefinitionArn"],
        jobQueue=aws["resourceArn"],
    )
    return result["jobId"]


if __name__ == "__main__":
    run("batch", submit)
