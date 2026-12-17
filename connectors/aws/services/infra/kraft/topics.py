"""Create the eight demo topics and restrict each service to its topics and consumer group."""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.admin.acl_resource import (
    ACL,
    ACLOperation,
    ACLPermissionType,
    ResourcePattern,
    ResourceType,
)
from pilot import COMMAND, OBSERVED, SERVICES, WORK


def configure(admin):
    names = [COMMAND, OBSERVED, *WORK.values()]
    missing = [NewTopic(name, 3, 1) for name in names if name not in admin.list_topics()]
    if missing:
        response = admin.create_topics(missing)
        if any(item[1] for item in response.topic_errors):
            raise RuntimeError("Topic creation failed")
    rules = []

    def allow(service, kind, resource, *operations):
        for operation in operations:
            rules.append(
                ACL(
                    f"User:{service}",
                    "*",
                    operation,
                    ACLPermissionType.ALLOW,
                    ResourcePattern(kind, resource),
                )
            )

    for service in SERVICES:
        if service == "console":
            reads, writes = [OBSERVED], [COMMAND]
        elif service == "connector":
            reads, writes = [COMMAND], [OBSERVED, *WORK.values()]
        elif service == "observer":
            reads, writes = [], [OBSERVED]
        else:
            reads, writes = [WORK[service]], [OBSERVED]
        for topic in reads:
            allow(service, ResourceType.TOPIC, topic, ACLOperation.DESCRIBE, ACLOperation.READ)
        for topic in writes:
            allow(service, ResourceType.TOPIC, topic, ACLOperation.DESCRIBE, ACLOperation.WRITE)
        if reads:
            allow(
                service,
                ResourceType.GROUP,
                "atlas-pilot-" + service,
                ACLOperation.DESCRIBE,
                ACLOperation.READ,
            )
        if writes:
            allow(service, ResourceType.CLUSTER, "kafka-cluster", ACLOperation.IDEMPOTENT_WRITE)
    results = admin.create_acls(rules)
    if results["failed"]:
        raise RuntimeError(f"ACL creation failed for {len(results['failed'])} entries")
    for entry in admin.describe_topics(names):
        assert len(entry["partitions"]) == 3
        assert all(len(part["replicas"]) == 1 for part in entry["partitions"])
    print(f"Verified {len(names)} topics and {len(rules)} ACLs")


def admin(**config):
    return KafkaAdminClient(api_version=(3, 9), **config)
