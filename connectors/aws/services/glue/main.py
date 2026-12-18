from shared.dispatch import client, run


def submit(aws, attempt):
    config = aws["configuration"]
    result = client("glue", aws, attempt).start_job_run(
        JobName=config["jobName"],
        Arguments={**config.get("arguments", {}), "--atlas_attempt": attempt},
    )
    return result["JobRunId"]


if __name__ == "__main__":
    run("glue", submit)
