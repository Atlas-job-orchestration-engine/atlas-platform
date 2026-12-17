"""Opt-in real executions through the same private CLI used by developers."""

import argparse
import json
import subprocess
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

from pilot import (
    CLUSTER,
    INSTANCE,
    WORK,
    batch,
    ecs,
    functions,
    glue_name,
    logs,
    session,
)

CLI = Path(__file__).resolve().parents[1] / "atlas"
BASE = "http://127.0.0.1:18765/api/"


def read(path):
    with urllib.request.urlopen(BASE + path, timeout=30) as result:
        return json.load(result)


def check(valid, message):
    if not valid:
        raise RuntimeError(message)


def register(modes):
    templates = json.loads(subprocess.check_output([CLI, "templates"]))
    jobs = {job["nodeId"].removeprefix("transform-"): job for job in templates}
    with tempfile.TemporaryDirectory() as folder:
        filename = Path(folder) / "jobs.json"
        filename.write_text(json.dumps([jobs[mode] for mode in modes]))
        result = json.loads(subprocess.check_output([CLI, "register", filename]))
    return dict(zip(modes, result["ids"], strict=True))


def native_result(mode, attempt, native, occurred_at):
    if mode == "ecs":
        response = ecs.describe_tasks(cluster=CLUSTER, tasks=[native])
        task = response["tasks"][0]
        check(
            task["startedBy"] == attempt
            and task["lastStatus"] == "STOPPED"
            and task["containers"][0].get("exitCode") == 0,
            "Unexpected ECS task or exit",
        )
    elif mode == "glue":
        run = session.client("glue").get_job_run(JobName=glue_name, RunId=native)["JobRun"]
        check(
            run["JobRunState"] == "SUCCEEDED" and run["Arguments"]["--atlas_attempt"] == attempt,
            "Unexpected Glue run",
        )
    elif mode in functions:
        start = int(datetime.fromisoformat(occurred_at).timestamp() * 1000) - 30000
        paginator = logs.get_paginator("filter_log_events")
        for _ in range(12):
            pages = paginator.paginate(
                logGroupName="/aws/lambda/" + functions[mode].split(":")[-1],
                startTime=start,
            )
            if any(
                native in event["message"] and attempt in event["message"]
                for page in pages
                for event in page["events"]
            ):
                return
            time.sleep(3)
        raise RuntimeError("No matching Lambda invocation in CloudWatch")
    elif mode == "batch":
        job = batch.describe_jobs(jobs=[native])["jobs"][0]
        check(
            job["jobName"] == "atlas-" + attempt
            and job["status"] == "SUCCEEDED"
            and job["container"]["exitCode"] == 0,
            "Unexpected Batch result",
        )
    elif mode == "ec2-ssm":
        result = session.client("ssm").get_command_invocation(CommandId=native, InstanceId=INSTANCE)
        check(result["Status"] == "Success" and result["ResponseCode"] == 0, "Unexpected SSM result")


def verify(mode, run):
    record = read("runs/" + run)
    command = record["command"]
    events = record["events"]
    observations = [e["observation"] for e in events if "observation" in e]
    check(command["route"]["workerId"] == "aws-" + mode, "Wrong command route")
    received = [e for e in events if e["message"] == "Adapter received command"]
    check(
        len(received) == 1 and received[0]["service"] == mode and received[0]["topic"] == WORK[mode],
        "Unexpected adapter delivery",
    )
    for i, event in enumerate(observations, 1):
        check(
            event["workerId"] == "aws-" + mode
            and event["jobRunId"] == run
            and event["causationId"] == command["eventId"]
            and event["attemptId"] == command["attemptId"]
            and event["observationSequence"] == i,
            "Observation correlation mismatch",
        )
    check(observations, "No Kafka observations")
    last = observations[-1]
    print(
        mode,
        run,
        " -> ".join(o["executionStatus"] for o in observations),
        last["nativeExecutionId"],
        last["evidence"],
        flush=True,
    )
    check(last["executionStatus"] == "SUCCEEDED", "Terminal success not observed")
    check(observations[0]["executionStatus"] == "SUBMITTED", "Missing acknowledgment")
    source = "AWS_LAMBDA_RESPONSE" if mode == "lambda-sync" else "AWS_EVENTBRIDGE"
    check(last["evidence"]["source"] == source, "Unexpected terminal source")
    native_result(mode, command["attemptId"], last["nativeExecutionId"], command["occurredAt"])
    print(mode, "AWS evidence verified", flush=True)


def execute(mode, ident):
    result = subprocess.run(
        [CLI, "run", ident, "--wait", "420"],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    run = next(
        (line.split()[1] for line in result.stdout.splitlines() if line.startswith("Sending ")), None
    )
    if not run:
        raise RuntimeError(result.stdout[-300:])
    verify(mode, run)
    check(result.returncode == 0, "CLI exited unsuccessfully")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("modes", nargs="+", choices=list(WORK))
    args = parser.parse_args()
    registrations = register(list(dict.fromkeys(args.modes)))
    failures = []
    with ThreadPoolExecutor(max_workers=len(WORK)) as pool:
        tasks = {pool.submit(execute, m, i): m for m, i in registrations.items()}
        for future in as_completed(tasks):
            try:
                future.result()
            except Exception as exc:
                print(tasks[future], str(exc), flush=True)
                failures.append(tasks[future])
    if failures:
        raise SystemExit("Unverified: " + ", ".join(failures))
