import hashlib
import json
import os
import re
import uuid
from datetime import datetime, timedelta, timezone

COMMAND = "atlas.execution.command.aws.v1"
OBSERVED = "atlas.execution.observed.aws.v1"
ROUTES = {
    "AWS_BATCH_JOB": "batch",
    "EC2_SSM_COMMAND": "ec2-ssm",
    "LAMBDA_SYNC": "lambda-sync",
    "LAMBDA_ASYNC": "lambda-async",
    "GLUE_ETL_JOB": "glue",
    "ECS_RUN_TASK": "ecs",
}
TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT"}
IDENTITY = (
    "tenantId",
    "applicationId",
    "nodeId",
    "jobType",
    "targetRef",
    "targetVersion",
    "jobDefinitionVersion",
)
LABELS = ("effectivePriority", "parameterSchemaRef", "observationPolicyRef", "exitCriteriaRef")
SAFE = re.compile(r"[A-Za-z0-9_.-]{1,128}")
REGION = os.environ.get("AWS_REGION", "ap-south-1")


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def encode(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)


def job_id(record):
    return hashlib.sha256(encode([record[k] for k in IDENTITY]).encode()).hexdigest()[:32]


def internal(mode):
    return f"atlas.internal.aws.{mode}.v1"


def target(mode):
    return json.loads(os.environ["TARGETS"])[mode]


def registered_target(job, lookup):
    if any(
        not isinstance(job.get(field), str) or not SAFE.fullmatch(job[field])
        for field in ("targetRef", "tenantId", "applicationId")
    ):
        raise ValueError("Set valid target, tenant and application IDs.")
    version = job.get("targetVersion")
    if type(version) is not int or not 1 <= version <= 1000000:
        raise ValueError("Invalid targetVersion")
    record = lookup("TARGET", f"{job['targetRef']}#{version}")
    if not record or any(
        job.get(field) != record[field] for field in ("jobType", "tenantId", "applicationId")
    ):
        raise ValueError(
            "Target is not approved for this tenant and application. "
            "Ask Atlas to register the AWS role and resources."
        )
    return record


def template(
    mode, aws, ref=None, version=1, tenant="finance", application="reconciliation", node=None
):
    return {
        "schemaVersion": 1,
        "jobType": next(kind for kind, route in ROUTES.items() if route == mode),
        "tenantId": tenant,
        "applicationId": application,
        "nodeId": node or "transform-" + mode,
        "jobDefinitionVersion": 1,
        "effectivePriority": "STANDARD",
        "submissionDeadlineSeconds": 600,
        "targetRef": ref or "mumbai-" + mode,
        "targetVersion": version,
        "parameterSchemaRef": mode + "-parameters-v1",
        "observationPolicyRef": mode + "-evidence-v1",
        "exitCriteriaRef": "finance-checks-v1",
        "parameters": {},
        "aws": aws,
    }


def normalize_job(job, lookup):
    if not isinstance(job, dict) or not {"targetRoleArn", "target", "externalIdRef"} <= job.keys():
        return job
    mode = ROUTES.get(job.get("jobType"))
    if not mode:
        raise ValueError("Select a supported AWS job type.")
    record = registered_target(job, lookup)
    aws = record["aws"]
    for field, expected in {
        "accountId": aws["accountId"],
        "region": aws["region"],
        "targetRoleArn": aws["roleArn"],
        "atlasSourceRoleArn": aws["atlasSourceRoleArn"],
        "target": record["target"],
    }.items():
        if job.get(field) != expected:
            raise ValueError(f"{field} does not match the approved target.")
    reference = job["externalIdRef"]
    if reference not in (
        aws["externalIdRef"],
        "REPLACE_WITH_ATLAS_BATCH_REGISTRATION_REFERENCE",
        "REPLACE_WITH_ATLAS_REGISTRATION_REFERENCE",
    ):
        raise ValueError("Use the external ID reference from the approved target template.")
    if job.get("parameterSchema", {}) != {}:
        raise ValueError("The approved test binding accepts no runtime parameter overrides.")
    result = template(
        mode,
        aws,
        job["targetRef"],
        job["targetVersion"],
        job["tenantId"],
        job["applicationId"],
        job.get("nodeId"),
    )
    for field in ("jobDefinitionVersion", "submissionDeadlineSeconds"):
        if field in job:
            result[field] = job[field]
    return result


def validate_job(job, lookup=None):
    if not isinstance(job, dict) or job.get("schemaVersion") != 1:
        raise ValueError("Use a version 1 job object.")
    allowed = set(IDENTITY + LABELS) | {
        "schemaVersion",
        "aws",
        "parameters",
        "submissionDeadlineSeconds",
    }
    if job.keys() != allowed:
        raise ValueError("Check these job fields: " + ", ".join(sorted(job.keys() ^ allowed)))
    for field in IDENTITY + LABELS:
        if field.endswith("Version"):
            if type(job[field]) is not int or not 1 <= job[field] <= 1000000:
                raise ValueError("Invalid " + field)
        elif not isinstance(job[field], str) or not SAFE.fullmatch(job[field]):
            raise ValueError("Invalid " + field)
    mode = ROUTES.get(job["jobType"])
    if not mode:
        raise ValueError("Select a supported AWS job type.")
    if job["aws"] != target(mode) or job["targetRef"] != "mumbai-" + mode:
        if lookup is None or registered_target(job, lookup)["aws"] != job["aws"]:
            raise ValueError("Use the exact AWS binding from an approved target template.")
    if job["parameters"] != {}:
        raise ValueError("These pilot jobs accept an empty parameters object.")
    seconds = job["submissionDeadlineSeconds"]
    if type(seconds) is not int or not 30 <= seconds <= 86400:
        raise ValueError("Set submissionDeadlineSeconds between 30 and 86400.")
    return mode


def request(job, lookup=None):
    mode = validate_job(job, lookup)
    run = str(uuid.uuid4())
    deadline = datetime.now(timezone.utc) + timedelta(seconds=job["submissionDeadlineSeconds"])
    return {
        **{k: job[k] for k in IDENTITY},
        "schemaVersion": 1,
        "eventType": "EXECUTION_REQUESTED",
        "eventId": str(uuid.uuid4()),
        "occurredAt": now(),
        "workflowRunId": str(uuid.uuid4()),
        "jobRunId": run,
        "attemptId": str(uuid.uuid4()),
        "attemptNumber": 1,
        "connectorType": "AWS",
        "idempotencyKey": job["tenantId"] + ":" + run + ":1",
        "correlationId": run,
        "effectivePriority": job["effectivePriority"],
        "parameters": job["parameters"],
        "submissionDeadlineAt": deadline.isoformat().replace("+00:00", "Z"),
        "route": {"workerId": "aws-" + mode, "routeVersion": 1},
    }


def native_partition(mode, account, region, identity):
    local = target(mode)
    if (account, region) == (local["accountId"], local["region"]):
        return "NATIVE#" + identity
    return f"NATIVE#{account}#{region}#{mode}#{identity}"


def key(cmd):
    return cmd["tenantId"] + ":" + cmd["jobRunId"]


def validate_command(cmd, message_key):
    if (
        not isinstance(cmd, dict)
        or cmd.get("schemaVersion") != 1
        or cmd.get("eventType") != "EXECUTION_REQUESTED"
    ):
        raise ValueError("Invalid request")
    mode = ROUTES[cmd["jobType"]]
    for field in ("eventId", "workflowRunId", "jobRunId", "attemptId", "correlationId"):
        uuid.UUID(str(cmd[field]))
    if (
        cmd["route"] != {"workerId": "aws-" + mode, "routeVersion": 1}
        or cmd["connectorType"] != "AWS"
        or cmd["attemptNumber"] != 1
        or cmd["idempotencyKey"] != key(cmd) + ":1"
        or message_key != key(cmd)
        or cmd["parameters"] != {}
        or not SAFE.fullmatch(cmd["tenantId"])
    ):
        raise ValueError("Invalid command binding")
    job_id(cmd)
    if datetime.fromisoformat(cmd["submissionDeadlineAt"]).tzinfo is None:
        raise ValueError("Invalid deadline")
    return mode


def expired(cmd):
    return datetime.now(timezone.utc) >= datetime.fromisoformat(cmd["submissionDeadlineAt"])


def observation(cmd, status, source, reference, seq, native=None, raw=None, timestamp=None):
    fields = (
        "tenantId",
        "applicationId",
        "workflowRunId",
        "nodeId",
        "jobRunId",
        "attemptId",
        "connectorType",
        "targetRef",
        "targetVersion",
        "correlationId",
    )
    kind = "NATIVE_TERMINAL" if status in TERMINAL else "NATIVE_PROGRESS"
    if source == "AWS_CONNECTOR" or source == "AWS_ADAPTER":
        kind = {
            "FAILED": "SUBMISSION_REJECTED",
            "UNKNOWN": "UNCERTAIN",
            "SUBMITTED": "SUBMISSION_ACKNOWLEDGED",
        }[status]
    event_id = uuid.uuid5(uuid.NAMESPACE_URL, cmd["attemptId"] + "/" + source + "/" + reference)
    return {
        **{k: cmd[k] for k in fields},
        "schemaVersion": 1,
        "eventType": "EXECUTION_OBSERVED",
        "eventId": str(event_id),
        "causationId": cmd["eventId"],
        "workerId": cmd["route"]["workerId"],
        "routeVersion": 1,
        "occurredAt": now(),
        "observedAt": timestamp or now(),
        "observationSequence": seq,
        "observationKind": kind,
        "executionStatus": status,
        "nativeExecutionId": native,
        "nativeStatus": raw,
        "evidence": {"source": source, "reference": reference},
    }
