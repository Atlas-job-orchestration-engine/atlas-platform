"""Wait for the target deployments, including the gap after old tasks drain."""

import time


def wait_for_release(describe, revisions, attempts=90, delay=10):
    for _ in range(attempts):
        services = describe(list(revisions))
        pending = []
        for name, revision in revisions.items():
            service = services[name]
            deployment = next(
                (item for item in service["deployments"] if item["taskDefinition"] == revision), None
            )
            if deployment and (
                deployment["rolloutState"] == "FAILED" or deployment["status"] != "PRIMARY"
            ):
                raise RuntimeError(
                    f"{name} failed or rolled back: {deployment.get('rolloutStateReason')}"
                )
            if not (
                deployment
                and deployment["rolloutState"] == "COMPLETED"
                and service["taskDefinition"] == revision
                and service["runningCount"] == service["desiredCount"] > 0
                and not service["pendingCount"]
                and len(service["deployments"]) == 1
            ):
                pending.append(name)
        if not pending:
            for revision in revisions.values():
                print("Verified", revision, flush=True)
            return
        print("Waiting for", ", ".join(pending), flush=True)
        time.sleep(delay)
    raise TimeoutError("Requested revisions failed to stabilize: " + ", ".join(pending))
