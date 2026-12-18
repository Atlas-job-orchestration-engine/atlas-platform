"""Reconcile immutable images to existing pilot services without infrastructure admin access."""

import hashlib
import json
import os
import subprocess
from pathlib import Path

from deploy import targets
from pilot import CLUSTER, NAME, REGISTRY, SERVICES, WORK, ecr, ecs
from rollout import wait_for_release

ROOT = Path(__file__).resolve().parents[1]


def fingerprint(service):
    digest = hashlib.sha256()
    sources = ["Dockerfile", "requirements.txt", "shared", service]
    if service == "console":
        sources.append("../docs/cross-account-onboarding.md")
    paths = subprocess.check_output(["git", "ls-files", "-z", *sources], cwd=ROOT)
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
        console_assets = (
            ["--target", "console", "--build-context", "onboarding=../docs"]
            if service == "console"
            else []
        )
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
                *console_assets,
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
    selected = os.getenv("RELEASE_SERVICE") or "all"
    if selected != "all" and selected not in SERVICES:
        raise ValueError("Unknown service")
    names = {NAME + "-" + s: s for s in SERVICES if selected in ("all", s)}
    revisions = {}
    starting = set()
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
        if (
            containers[0]["image"] == REGISTRY + "/" + NAME + "/" + service + ":bootstrap"
            and not states[family]["desiredCount"]
        ):
            starting.add(family)
        settings = next(entry for entry in containers[0]["environment"] if entry["name"] == "TARGETS")
        bindings = targets()
        if service in WORK:
            bindings = {service: bindings[service]}
        if containers[0]["image"] == desired and json.loads(settings["value"]) == bindings:
            print(family, "unchanged", flush=True)
            revisions[family] = task["taskDefinitionArn"]
            continue
        containers[0]["image"] = desired
        settings["value"] = json.dumps(bindings)
        attrs = ecs.meta.service_model.operation_model("RegisterTaskDefinition").input_shape.members
        new = ecs.register_task_definition(**{k: v for k, v in task.items() if k in attrs})
        revisions[family] = new["taskDefinition"]["taskDefinitionArn"]
    for family, revision in revisions.items():
        if states[family]["taskDefinition"] != revision:
            options = {"desiredCount": 1} if family in starting else {}
            ecs.update_service(cluster=CLUSTER, service=family, taskDefinition=revision, **options)
            print("Rolling out", revision, flush=True)
    wait_for_release(describe, revisions)


if __name__ == "__main__":
    main()
