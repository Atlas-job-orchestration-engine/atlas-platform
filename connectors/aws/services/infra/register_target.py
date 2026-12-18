"""Approve a target binding, authorize its worker, and provision observation routing."""

import argparse
import getpass
import hashlib
import json
import sys
from pathlib import Path

from botocore.exceptions import ClientError

from pilot import (
    ACCOUNT,
    NAME,
    QUEUE,
    REGION,
    SERVICES,
    TABLE,
    events,
    iam,
    policy,
    queue_id,
    session,
    sqs,
    tag_list,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from shared.contracts import encode
from shared.target_policy import binding, event_pattern

BUS = NAME + "-cross-account"
BUS_ARN = f"arn:aws:events:{REGION}:{ACCOUNT}:event-bus/{BUS}"
TABLE_ARN = f"arn:aws:dynamodb:{REGION}:{ACCOUNT}:table/{TABLE}"


def registry_read():
    for service in SERVICES:
        actions = ["dynamodb:GetItem"]
        if service == "console":
            actions.append("dynamodb:Query")
        statement = {
            "Effect": "Allow",
            "Action": actions,
            "Resource": TABLE_ARN,
            "Condition": {"ForAllValues:StringEquals": {"dynamodb:LeadingKeys": ["TARGET"]}},
        }
        iam.put_role_policy(
            RoleName=f"{NAME}-{service}",
            PolicyName="AtlasTargetRead",
            PolicyDocument=policy([statement]),
        )


def configure_receiver(record, identifier):
    pattern = event_pattern(record)
    if pattern is None:
        return
    try:
        events.describe_event_bus(Name=BUS)
    except events.exceptions.ResourceNotFoundException:
        events.create_event_bus(Name=BUS, Tags=tag_list)
    account = record["aws"]["accountId"]
    statement = {
        "Sid": "AtlasCross" + identifier,
        "Effect": "Allow",
        "Principal": {"AWS": f"arn:aws:iam::{account}:root"},
        "Action": "events:PutEvents",
        "Resource": BUS_ARN,
        "Condition": {
            "StringEquals": {
                "aws:PrincipalArn": f"arn:aws:iam::{account}:role/AtlasEventForwarderRole",
            }
        },
    }
    current = events.describe_event_bus(Name=BUS)
    existing = json.loads(current.get("Policy") or '{"Statement": []}')["Statement"]
    retained = [item for item in existing if item["Sid"] != statement["Sid"]]
    events.put_permission(EventBusName=BUS, Policy=policy(retained + [statement]))
    rule = "atlas-cross-" + identifier
    arn = events.put_rule(
        Name=rule,
        EventBusName=BUS,
        State="ENABLED",
        EventPattern=json.dumps(pattern),
        Tags=tag_list,
    )["RuleArn"]
    queue = sqs.get_queue_url(QueueName=QUEUE)["QueueUrl"]
    attributes = sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["Policy"])["Attributes"]
    statements = json.loads(attributes.get("Policy") or '{"Statement": []}')["Statement"]
    sid = statement["Sid"]
    statements = [item for item in statements if item.get("Sid") != sid]
    statements.append(
        {
            "Sid": sid,
            "Effect": "Allow",
            "Principal": {"Service": "events.amazonaws.com"},
            "Action": "sqs:SendMessage",
            "Resource": queue_id,
            "Condition": {"ArnEquals": {"aws:SourceArn": arn}},
        }
    )
    sqs.set_queue_attributes(QueueUrl=queue, Attributes={"Policy": policy(statements)})
    result = events.put_targets(
        EventBusName=BUS, Rule=rule, Targets=[{"Id": "status", "Arn": queue_id}]
    )
    if result["FailedEntryCount"]:
        raise RuntimeError(result["FailedEntries"])


def register(handoff, external_id):
    if not external_id:
        raise ValueError("Provide the Atlas-issued external ID.")
    record = binding(handoff, ACCOUNT)
    key = {"pk": "TARGET", "sk": f"{record['targetRef']}#{record['targetVersion']}"}
    table = session.resource("dynamodb").Table(TABLE)
    previous = table.get_item(Key=key, ConsistentRead=True).get("Item")
    if previous and json.loads(previous["body"]) != record:
        raise ValueError("This target version is immutable. Increment targetVersion.")
    # Reserve the binding before changing IAM. A failed registration can be resumed,
    # and a competing approval cannot grant a different role for the same version.
    reservation = {**key, "pk": "TARGET_CONFIG"}
    try:
        table.put_item(
            Item={**reservation, "body": encode(record)},
            ConditionExpression="attribute_not_exists(pk)",
        )
    except ClientError as exc:
        existing = table.get_item(Key=reservation, ConsistentRead=True).get("Item")
        if (
            exc.response["Error"]["Code"] != "ConditionalCheckFailedException"
            or not existing
            or json.loads(existing["body"]) != record
        ):
            raise
    aws = record["aws"]
    parameter = aws["externalIdRef"]
    ssm = session.client("ssm")
    try:
        ssm.put_parameter(Name=parameter, Type="SecureString", Value=external_id, Tags=tag_list)
    except ssm.exceptions.ParameterAlreadyExists:
        actual = ssm.get_parameter(Name=parameter, WithDecryption=True)["Parameter"]["Value"]
        if actual != external_id:
            raise ValueError("The external ID for this immutable target version already exists.")
    identifier = hashlib.sha256(key["sk"].encode()).hexdigest()[:20]
    registry_read()
    statement = [
        {
            "Effect": "Allow",
            "Action": "sts:AssumeRole",
            "Resource": aws["roleArn"],
            "Condition": {"StringEquals": {"sts:ExternalId": external_id}},
        },
        {
            "Effect": "Allow",
            "Action": "ssm:GetParameter",
            "Resource": f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{parameter}",
        },
    ]
    iam.put_role_policy(
        RoleName=aws["atlasSourceRoleArn"].split("/")[-1],
        PolicyName="AtlasTarget" + identifier,
        PolicyDocument=policy(statement),
    )
    configure_receiver(record, identifier)
    if not previous:
        try:
            table.put_item(
                Item={**key, "body": encode(record)}, ConditionExpression="attribute_not_exists(pk)"
            )
        except ClientError as exc:
            winner = table.get_item(Key=key, ConsistentRead=True).get("Item")
            if (
                exc.response["Error"]["Code"] != "ConditionalCheckFailedException"
                or not winner
                or json.loads(winner["body"]) != record
            ):
                raise
    print("Registered", key["sk"], aws["accountId"], aws["region"])
    if event_pattern(record):
        print("AWS event receiver:", BUS_ARN)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("handoff", type=Path)
    args = parser.parse_args()
    register(json.loads(args.handoff.read_text()), getpass.getpass("Atlas-issued external ID: "))
