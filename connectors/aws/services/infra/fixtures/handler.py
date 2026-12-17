from uuid import UUID


def run(event, context):
    attempt = str(UUID(event["attemptId"]))
    print("Atlas attempt", attempt, context.aws_request_id)
    return {"attemptId": attempt, "requestId": context.aws_request_id}
