from shared.dispatch import client, run


def submit(aws, attempt):
    result = client("glue", aws).start_job_run(
        JobName=aws["configuration"]["jobName"], Arguments={"--atlas_attempt": attempt}
    )
    return result["JobRunId"]


if __name__ == "__main__":
    run("glue", submit)
