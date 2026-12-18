from shared.dispatch import Rejected, client, run


def submit(aws, attempt):
    config = aws["configuration"]
    placement = (
        {"capacityProviderStrategy": config["capacityProviderStrategy"]}
        if "capacityProviderStrategy" in config
        else {"launchType": config.get("launchType", "FARGATE")}
    )
    security_groups = config.get("securityGroups") or [config["securityGroup"]]
    result = client("ecs", aws, attempt).run_task(
        cluster=config["clusterArn"],
        taskDefinition=aws["resourceArn"],
        **placement,
        count=1,
        startedBy=attempt,
        clientToken=attempt,
        networkConfiguration={
            "awsvpcConfiguration": {
                "subnets": config["subnets"],
                "securityGroups": security_groups,
                "assignPublicIp": config.get("assignPublicIp", "ENABLED"),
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
