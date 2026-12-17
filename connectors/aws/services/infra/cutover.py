"""Stage a Kafka release, pause admission, and switch ECS with a saved rollback plan."""

import argparse
import json
import time
from pathlib import Path

from kafka_endpoint import CONNECTION, PREFIX, container_settings
from pilot import (
    ACCOUNT,
    CLUSTER,
    NAME,
    REGION,
    SERVICES,
    allow,
    ecs,
    iam,
    policy,
    session,
)
from release import describe, image
from rollout import wait_for_release

sso = session.client("ssm")
NAMES = {NAME + "-" + service: service for service in SERVICES}


def store_passwords(folder, endpoint):
    ca = (folder / "ca.pem").read_text()
    passwords = dict(line.split("=", 1) for line in (folder / "scram").read_text().splitlines())
    resources = []
    for name in SERVICES:
        parameter = PREFIX + name
        resources.append(f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{parameter}")
        try:
            sso.put_parameter(Name=parameter, Value=passwords[name], Type="SecureString")
        except sso.exceptions.ParameterAlreadyExists:
            existing = sso.get_parameter(Name=parameter, WithDecryption=True)["Parameter"]["Value"]
            if existing != passwords[name]:
                raise RuntimeError("Existing Kafka password differs for " + name)
    iam.put_role_policy(
        RoleName=NAME + "-execution",
        PolicyName="KafkaPasswords",
        PolicyDocument=policy([allow("ssm:GetParameters", resources)]),
    )
    return {"endpoint": endpoint, "ca": ca}


def prepare(path, folder, endpoint):
    connection = store_passwords(folder, endpoint)
    states = describe(list(NAMES))
    if any(
        s["desiredCount"] < 1 or s["deployments"][0]["rolloutState"] != "COMPLETED"
        for s in states.values()
    ):
        raise RuntimeError("Services must be stable for staging")
    plan = {}
    attrs = ecs.meta.service_model.operation_model("RegisterTaskDefinition").input_shape.members
    for family, service in NAMES.items():
        old = states[family]["taskDefinition"]
        task = ecs.describe_task_definition(taskDefinition=old)["taskDefinition"]
        container = task["containerDefinitions"][0]
        container["image"] = image(service)
        container_settings(container, service, connection)
        new = ecs.register_task_definition(**{k: v for k, v in task.items() if k in attrs})
        plan[family] = {
            "old": old,
            "new": new["taskDefinition"]["taskDefinitionArn"],
            "count": states[family]["desiredCount"],
        }
        print("Staged", plan[family]["new"], flush=True)
    path.write_text(json.dumps(plan, indent=2))
    # Keep the endpoint and CA for operator tooling. No credentials in this parameter.
    sso.put_parameter(Name=CONNECTION, Value=json.dumps(connection), Type="String", Overwrite=True)


def stop(names):
    for name in names:
        ecs.update_service(cluster=CLUSTER, service=name, desiredCount=0)
    for _ in range(90):
        if all(s["runningCount"] == s["pendingCount"] == 0 for s in describe(list(names)).values()):
            return
        time.sleep(5)
    raise RuntimeError("Service shutdown did not finish")


def switch(plan, direction):
    states = describe(list(plan))
    if any(s["taskDefinition"] not in (plan[n]["new"], plan[n]["old"]) for n, s in states.items()):
        raise RuntimeError("An unrelated release changed the service. Review the saved plan.")
    stop(plan)
    for name, entry in plan.items():
        ecs.update_service(
            cluster=CLUSTER, service=name, taskDefinition=entry[direction], desiredCount=entry["count"]
        )
    wait_for_release(describe, {n: e[direction] for n, e in plan.items()})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "pause", "resume", "switch", "rollback"))
    parser.add_argument("plan", type=Path)
    parser.add_argument("--folder", type=Path)
    parser.add_argument("--endpoint")
    args = parser.parse_args()
    if args.action == "prepare":
        prepare(args.plan, args.folder, args.endpoint)
    else:
        plan = json.loads(args.plan.read_text())
        console = NAME + "-console"
        if args.action == "pause":
            stop([console])
        elif args.action == "resume":
            ecs.update_service(cluster=CLUSTER, service=console, desiredCount=plan[console]["count"])
        else:
            switch(plan, "new" if args.action == "switch" else "old")
