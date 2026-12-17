from shared.dispatch import Rejected, client, run


def submit(aws, attempt):
    config = aws["configuration"]
    result = client("ecs", aws).run_task(
        cluster=config["clusterArn"],
        taskDefinition=aws["resourceArn"],
        launchType="FARGATE",
        count=1,
        startedBy=attempt,
        clientToken=attempt,
        networkConfiguration={
            "awsvpcConfiguration": {
                "subnets": config["subnets"],
                "securityGroups": [config["securityGroup"]],
                "assignPublicIp": "ENABLED",
            }
        },
    )
    if result.get("failures") and not result.get("tasks"):
        raise Rejected("ECS_RUN_TASK_REJECTED")
    if len(result.get("tasks", [])) != 1:
        raise ValueError("Unexpected RunTask response")
    return result["tasks"][0]["taskArn"]


if __name__ == "__main__":
    run("ecs", submit)
