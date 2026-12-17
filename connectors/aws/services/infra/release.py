"""Reconcile immutable images to existing pilot services without infrastructure admin access."""

import hashlib
import subprocess
from pathlib import Path

from pilot import CLUSTER, NAME, REGISTRY, SERVICES, ecr, ecs

ROOT = Path(__file__).resolve().parents[1]


def fingerprint(service):
    digest = hashlib.sha256()
    paths = subprocess.check_output(
        ["git", "ls-files", "-z", "Dockerfile", "requirements.txt", "shared", service], cwd=ROOT
    )
    for path in sorted(paths.decode().split("\0")):
        if path:
            digest.update(path.encode() + b"\0")
            digest.update(hashlib.sha256((ROOT / path).read_bytes()).digest())
    return "src-" + digest.hexdigest()


def image(service):
    repo = NAME + "/" + service
    tag = fingerprint(service)
    uri = REGISTRY + "/" + repo

    def lookup():
        return ecr.describe_images(repositoryName=repo, imageIds=[{"imageTag": tag}])["imageDetails"][
            0
        ]["imageDigest"]

    try:
        digest = lookup()
    except ecr.exceptions.ImageNotFoundException:
        subprocess.run(
            [
                "docker",
                "buildx",
                "build",
                "--platform",
                "linux/arm64",
                "--provenance=false",
                "--build-arg",
                "SERVICE=" + service,
                "--tag",
                uri + ":" + tag,
                "--push",
                ".",
            ],
            cwd=ROOT,
            check=True,
        )
        digest = lookup()
    return uri + "@" + digest


def describe(names):
    result = ecs.describe_services(cluster=CLUSTER, services=names)
    if result["failures"] or len(result["services"]) != len(names):
        raise RuntimeError("Pilot services missing")
    return {s["serviceName"]: s for s in result["services"]}


def main():
    names = {NAME + "-" + s: s for s in SERVICES}
    revisions = {}
    states = describe(list(names))
    # Prepare the whole release before updating any service.
    for family, service in names.items():
        task = ecs.describe_task_definition(taskDefinition=states[family]["taskDefinition"])[
            "taskDefinition"
        ]
        containers = task["containerDefinitions"]
        if task["family"] != family or len(containers) != 1 or containers[0]["name"] != service:
            raise RuntimeError("Unrecognized service configuration: " + family)
        desired = image(service)
        if containers[0]["image"] == desired:
            print(family, "unchanged", flush=True)
            revisions[family] = task["taskDefinitionArn"]
            continue
        containers[0]["image"] = desired
        attrs = ecs.meta.service_model.operation_model("RegisterTaskDefinition").input_shape.members
        new = ecs.register_task_definition(**{k: v for k, v in task.items() if k in attrs})
        revisions[family] = new["taskDefinition"]["taskDefinitionArn"]
    for family, revision in revisions.items():
        if states[family]["taskDefinition"] != revision:
            ecs.update_service(cluster=CLUSTER, service=family, taskDefinition=revision)
            print("Rolling out", revision, flush=True)
    ecs.get_waiter("services_stable").wait(
        cluster=CLUSTER, services=list(names), WaiterConfig={"Delay": 10, "MaxAttempts": 90}
    )
    for family, state in describe(list(names)).items():
        if (
            state["taskDefinition"] != revisions[family]
            or not state["runningCount"]
            or state["deployments"][0]["rolloutState"] != "COMPLETED"
        ):
            raise RuntimeError(f"{family} rolled back or failed to stabilize")
        print("Verified", revisions[family], flush=True)


if __name__ == "__main__":
    main()
