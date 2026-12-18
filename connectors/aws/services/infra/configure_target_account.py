"""Run in the target account to configure the approved Atlas role and event forwarding."""

import argparse
import getpass
import hashlib
import json
import os
import sys
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from shared.contracts import ROUTES
from shared.target_policy import binding, event_pattern, permissions

ATLAS_ACCOUNT = "117889972903"
ATLAS_BUS = f"arn:aws:events:ap-south-1:{ATLAS_ACCOUNT}:event-bus/atlas-pilot-cross-account"


def merge_trust(iam, name, statement):
    current = iam.get_role(RoleName=name)["Role"]["AssumeRolePolicyDocument"]["Statement"]
    if isinstance(current, dict):
        current = [current]
    statements = [item for item in current if item.get("Sid") != statement["Sid"]]
    iam.update_assume_role_policy(
        RoleName=name,
        PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": statements + [statement]}),
    )


def configure(handoff, external_id):
    record = binding(handoff, ATLAS_ACCOUNT)
    aws = record["aws"]
    resolve = boto3.Session(profile_name=os.getenv("AWS_PROFILE"), region_name=aws["region"])
    if resolve.client("sts").get_caller_identity()["Account"] != aws["accountId"]:
        raise RuntimeError("Select credentials for the target AWS account.")
    iam = resolve.client("iam")
    name = aws["roleArn"].split("/")[-1]
    if iam.get_role(RoleName=name)["Role"]["Arn"] != aws["roleArn"]:
        raise RuntimeError("The role ARN does not match the approved target.")
    identifier = hashlib.sha256(
        f"{record['targetRef']}#{record['targetVersion']}".encode()
    ).hexdigest()[:20]
    trust = {
        "Sid": "AtlasTarget" + identifier,
        "Effect": "Allow",
        "Principal": {"AWS": aws["atlasSourceRoleArn"]},
        "Action": "sts:AssumeRole",
        "Condition": {"StringEquals": {"sts:ExternalId": external_id}},
    }
    merge_trust(iam, name, trust)
    mode = ROUTES[record["jobType"]]
    api = {"ec2-ssm": "ssm", "lambda-sync": "lambda", "lambda-async": "lambda"}.get(mode, mode)
    iam.put_role_policy(
        RoleName=name,
        PolicyName="AtlasTarget" + identifier,
        PolicyDocument=json.dumps({"Version": "2012-10-17", "Statement": permissions(api, aws)}),
    )

    pattern = event_pattern(record)
    if pattern is None:
        return
    events = resolve.client("events")
    rule = "atlas-forward-" + identifier
    arn = events.put_rule(Name=rule, State="ENABLED", EventPattern=json.dumps(pattern))["RuleArn"]
    forwarding = "AtlasEventForwarderRole"
    event_trust = {
        "Sid": "AtlasEvent" + identifier,
        "Effect": "Allow",
        "Principal": {"Service": "events.amazonaws.com"},
        "Action": "sts:AssumeRole",
        "Condition": {
            "StringEquals": {"aws:SourceAccount": aws["accountId"]},
            "ArnEquals": {"aws:SourceArn": arn},
        },
    }
    try:
        role = iam.get_role(RoleName=forwarding)["Role"]
        merge_trust(iam, forwarding, event_trust)
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "NoSuchEntity":
            raise
        role = iam.create_role(
            RoleName=forwarding,
            AssumeRolePolicyDocument=json.dumps(
                {"Version": "2012-10-17", "Statement": [event_trust]}
            ),
        )["Role"]
    iam.put_role_policy(
        RoleName=forwarding,
        PolicyName="AtlasEvent" + identifier,
        PolicyDocument=json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": "events:PutEvents",
                        "Resource": ATLAS_BUS,
                    }
                ],
            }
        ),
    )
    result = events.put_targets(
        Rule=rule, Targets=[{"Id": "atlas", "Arn": ATLAS_BUS, "RoleArn": role["Arn"]}]
    )
    if result["FailedEntryCount"]:
        raise RuntimeError(result["FailedEntries"])
    print("Configured the target role and event forwarding for", record["targetRef"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("handoff", type=Path)
    args = parser.parse_args()
    external_id = getpass.getpass("Atlas-issued external ID: ")
    if not external_id:
        raise ValueError("Enter the external ID supplied by Atlas.")
    configure(json.loads(args.handoff.read_text()), external_id)
