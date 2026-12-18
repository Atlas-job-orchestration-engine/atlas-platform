from shared.dispatch import Rejected, client, run


def submit(aws, attempt):
    batch = client("batch", aws, attempt)
    if aws.get("credentialRef") == "sts-assume-role":
        config = aws["configuration"]
        queues = batch.describe_job_queues(jobQueues=[aws["resourceArn"]])["jobQueues"]
        expected = config["computeEnvironmentArn"]
        if (
            len(queues) != 1
            or queues[0]["state"] != "ENABLED"
            or queues[0]["status"] != "VALID"
            or [item["computeEnvironment"] for item in queues[0]["computeEnvironmentOrder"]]
            != [expected]
        ):
            raise Rejected("BATCH_QUEUE_BINDING_MISMATCH")
        environments = batch.describe_compute_environments(computeEnvironments=[expected])[
            "computeEnvironments"
        ]
        if (
            len(environments) != 1
            or environments[0]["state"] != "ENABLED"
            or environments[0]["status"] != "VALID"
        ):
            raise Rejected("BATCH_COMPUTE_ENVIRONMENT_UNAVAILABLE")
    result = batch.submit_job(
        jobName="atlas-" + attempt,
        jobDefinition=aws["configuration"]["jobDefinitionArn"],
        jobQueue=aws["resourceArn"],
    )
    return result["jobId"]


if __name__ == "__main__":
    run("batch", submit)
