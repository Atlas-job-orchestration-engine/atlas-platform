"""Reconcile the four connector teams' private Kafka topics, SCRAM users and ACLs."""

import argparse
import re
import secrets
import shlex
import socket
import ssl
import subprocess

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.admin.acl_resource import (
    ACL,
    ACLFilter,
    ACLOperation,
    ACLPermissionType,
    ACLResourcePatternType,
    ResourcePattern,
    ResourcePatternFilter,
    ResourceType,
)
from kafka_endpoint import registered_connection
from kraft.team_config import TEAM_PARAMETERS, TEAMS, username
from kraft.topics import configure
from pilot import COMMAND, OBSERVED, WORK, session


def settings(connection, principal, password):
    return {
        "bootstrap_servers": [connection["endpoint"]],
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "SCRAM-SHA-512",
        "sasl_plain_username": principal,
        "sasl_plain_password": password,
        "ssl_context": ssl.create_default_context(cadata=connection["ca"]),
        "api_version": (3, 9),
    }


def admin_tunnel(broker, port, forward_port):
    """Redirect the socket address only; TLS still verifies the advertised broker IP."""
    resolve = socket.getaddrinfo

    def tunneled(host, service, *args, **kwargs):
        if host == broker and str(service) == str(port):
            return resolve("127.0.0.1", forward_port, *args, **kwargs)
        return resolve(host, service, *args, **kwargs)

    socket.getaddrinfo = tunneled


def credential(ssm, team, apply):
    name = TEAM_PARAMETERS + team + "/password"
    try:
        return ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"]
    except ssm.exceptions.ParameterNotFound:
        if not apply:
            raise RuntimeError(f"Missing Kafka credential for {team}") from None
        password = secrets.token_urlsafe(36)
        ssm.put_parameter(
            Name=name,
            Value=password,
            Type="SecureString",
            Description="Atlas Kafka " + username(team),
        )
        return password


def configure_user(ssh_config, ssh_host, endpoint, principal, password):
    if not re.fullmatch(r"[A-Za-z0-9_-]+", password):
        raise ValueError("Unexpected generated SCRAM password format")
    script = """set -eu
umask 077
config=$(mktemp)
trap 'unlink "$config"' EXIT
cat > "$config"
export JAVA_HOME=/opt/atlas-java KAFKA_HEAP_OPTS="-Xms32m -Xmx128m"
/opt/atlas-kafka/bin/kafka-configs.sh --bootstrap-server "$1" \
    --command-config /etc/atlas-kafka/admin.properties --alter --entity-type users \
    --entity-name "$2" --add-config-file "$config"
"""
    remote = (
        "sudo bash -c "
        + shlex.quote(script)
        + " _ "
        + shlex.join([endpoint, principal])
    )
    result = subprocess.run(
        ["ssh", "-F", ssh_config, ssh_host, remote],
        input=f"SCRAM-SHA-512=iterations=8192,password={password}\n",
        text=True,
        capture_output=True,
        timeout=90,
    )
    if result.returncode:
        raise RuntimeError(
            f"SCRAM configuration failed for {principal}; inspect the broker privately"
        )


def rules(team):
    principal = "User:" + username(team)
    allowed = ACLPermissionType.ALLOW
    topics = [
        ACL(
            principal,
            "*",
            operation,
            allowed,
            ResourcePattern(ResourceType.TOPIC, topic),
        )
        for topic in TEAMS[team]
        for operation in (ACLOperation.DESCRIBE, ACLOperation.READ, ACLOperation.WRITE)
    ]
    groups = [
        ACL(
            principal,
            "*",
            operation,
            allowed,
            ResourcePattern(
                ResourceType.GROUP,
                username(team) + "-",
                ACLResourcePatternType.PREFIXED,
            ),
        )
        for operation in (ACLOperation.DESCRIBE, ACLOperation.READ)
    ]
    cluster = ACL(
        principal,
        "*",
        ACLOperation.IDEMPOTENT_WRITE,
        allowed,
        ResourcePattern(ResourceType.CLUSTER, "kafka-cluster"),
    )
    return [*topics, *groups, cluster]


def acl_identity(acl):
    pattern = acl.resource_pattern
    return (
        acl.principal,
        acl.host,
        acl.operation,
        acl.permission_type,
        pattern.resource_type,
        pattern.resource_name,
        pattern.pattern_type,
    )


def current_rules(admin, team):
    predicate = ACLFilter(
        "User:" + username(team),
        None,
        ACLOperation.ANY,
        ACLPermissionType.ANY,
        ResourcePatternFilter(ResourceType.ANY, None, ACLResourcePatternType.ANY),
    )
    return {acl_identity(acl) for acl in admin.describe_acls(predicate)[0]}


def ensure_topics(admin, apply):
    names = {topic for pair in TEAMS.values() for topic in pair}
    missing = names - set(admin.list_topics())
    if missing and not apply:
        raise RuntimeError("Team topics are missing")
    if missing:
        result = admin.create_topics(
            [
                NewTopic(
                    name,
                    3,
                    1,
                    topic_configs={
                        "retention.ms": "86400000",
                        "retention.bytes": "8388608",
                        "segment.bytes": "1048576",
                    },
                )
                for name in sorted(missing)
            ]
        )
        if any(item[1] for item in result.topic_errors):
            raise RuntimeError("Team topic creation failed")
    all_names = names | {COMMAND, OBSERVED, *WORK.values()}
    for topic in admin.describe_topics(sorted(all_names)):
        if topic["error_code"] or len(topic["partitions"]) != 3:
            raise RuntimeError(
                "Unexpected Kafka topic configuration: " + topic["topic"]
            )
        if any(
            len(p["replicas"]) != 1 or p["leader"] < 0 or len(p["isr"]) != 1
            for p in topic["partitions"]
        ):
            raise RuntimeError("Kafka partition is not healthy: " + topic["topic"])


def check_team(connection, team, password):
    client = KafkaAdminClient(**settings(connection, username(team), password))
    try:
        visible = {name for name in client.list_topics() if not name.startswith("__")}
        if visible != set(TEAMS[team]):
            raise RuntimeError(f"Unexpected visible topic scope for {team}")
    finally:
        client.close()


def main(args):
    connection = registered_connection()
    if not connection:
        raise RuntimeError("No registered private Kafka connection")
    if args.forward_port:
        broker, port = connection["endpoint"].split(":")
        admin_tunnel(broker, port, args.forward_port)
    ssm = session.client("ssm")
    admin_password = ssm.get_parameter(
        Name="/atlas/pilot/kafka/operator/scram-admin", WithDecryption=True
    )["Parameter"]["Value"]
    admin = KafkaAdminClient(**settings(connection, "broker-admin", admin_password))
    try:
        if args.apply:
            configure(admin)
        ensure_topics(admin, args.apply)
        for team in TEAMS:
            password = credential(ssm, team, args.apply)
            desired = rules(team)
            current = current_rules(admin, team)
            expected = {acl_identity(acl) for acl in desired}
            if current - expected:
                raise RuntimeError(
                    f"Unexpected extra Kafka ACL for {team}; review before changing it"
                )
            if args.apply:
                missing = [acl for acl in desired if acl_identity(acl) not in current]
                if missing and admin.create_acls(missing)["failed"]:
                    raise RuntimeError(f"Kafka ACL creation failed for {team}")
                # Set the same secure-store password. No rotation or new credentials on reconciling.
                configure_user(
                    args.ssh_config,
                    args.ssh_host,
                    connection["endpoint"],
                    username(team),
                    password,
                )
            if current_rules(admin, team) != expected:
                raise RuntimeError(f"Kafka ACL mismatch for {team}")
            check_team(connection, team, password)
            print(f"Verified {team} SCRAM credentials and isolated topics/group ACLs")
        print("Verified all eight AWS and eight team topics")
    finally:
        admin.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Create or reconcile topics and credentials",
    )
    parser.add_argument(
        "--forward-port",
        type=int,
        help="Local TCP forwarding port for the advertised private broker",
    )
    parser.add_argument(
        "--ssh-config", help="Operator OpenSSH config for the private broker"
    )
    parser.add_argument("--ssh-host", default="atlas-kraft")
    args = parser.parse_args()
    if args.apply and not args.ssh_config:
        parser.error("--apply requires the operator's --ssh-config")
    main(args)
