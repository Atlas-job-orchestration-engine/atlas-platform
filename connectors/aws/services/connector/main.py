import logging

from shared.contracts import (
    COMMAND,
    expired,
    internal,
    job_id,
    observation,
    validate_command,
    validate_job,
)
from shared.runtime import consume, get, publish, send, trace


def route(cmd, message_key):
    try:
        mode = validate_command(cmd, message_key)
    except (ValueError, TypeError, KeyError, AttributeError):
        logging.warning("Rejected malformed AWS command")
        return
    trace(cmd, "Connector", "Command received", topic=COMMAND)
    job = get("JOB", job_id(cmd))
    reason = None
    if not job:
        reason = "JOB_NOT_FOUND"
    else:
        try:
            if validate_job(job, get) != mode or job["effectivePriority"] != cmd.get(
                "effectivePriority"
            ):
                reason = "JOB_MISMATCH"
        except (ValueError, KeyError, TypeError):
            reason = "JOB_MISMATCH"
    if not reason and expired(cmd):
        reason = "DEADLINE_EXPIRED"
    if reason:
        trace(cmd, "Connector", reason)
        publish(cmd, observation(cmd, "FAILED", "AWS_CONNECTOR", reason, 1))
        return
    topic = internal(mode)
    trace(cmd, "Connector", "Job verified in DynamoDB", topic=topic)
    result = send("INTERNAL", topic, cmd, cmd)
    trace(cmd, "Connector", "Adapter command published", topic=topic, offset=result.offset)


if __name__ == "__main__":
    consume("EXTERNAL", COMMAND, "connector", route)
