"""Cross-account targets use the appropriate worker and pinned session policy."""

import unittest
from unittest.mock import Mock, patch

from shared.contracts import ROUTES
from shared.dispatch import client
from shared.target_policy import binding, event_pattern, permissions

ATLAS = "117889972903"
ACCOUNT = "123456789012"
REGION = "ap-southeast-2"


def handoff(kind, target):
    mode = ROUTES[kind]
    return {
        "jobType": kind,
        "tenantId": "finance",
        "applicationId": "app",
        "nodeId": "job",
        "targetRef": "external-" + mode,
        "targetVersion": 1,
        "accountId": ACCOUNT,
        "region": REGION,
        "targetRoleArn": f"arn:aws:iam::{ACCOUNT}:role/Worker",
        "atlasSourceRoleArn": f"arn:aws:iam::{ATLAS}:role/atlas-pilot-{mode}",
        "target": target,
    }


def arn(service, suffix):
    return f"arn:aws:{service}:{REGION}:{ACCOUNT}:{suffix}"


class CrossAccountTest(unittest.TestCase):
    def test_each_worker_uses_pinned_account_and_resources(self):
        cases = {
            "AWS_BATCH_JOB": (
                "batch",
                "batch:SubmitJob",
                {
                    "jobQueueArn": arn("batch", "job-queue/test"),
                    "jobDefinitionArn": arn("batch", "job-definition/test:1"),
                    "computeEnvironmentArn": arn("batch", "compute-environment/test"),
                },
            ),
            "EC2_SSM_COMMAND": (
                "ssm",
                "ssm:SendCommand",
                {
                    "instanceArn": arn("ec2", "instance/i-test"),
                    "documentArn": arn("ssm", "document/test"),
                    "documentVersion": "1",
                    "pluginName": "aws:runShellScript",
                },
            ),
            "LAMBDA_SYNC": (
                "lambda",
                "lambda:InvokeFunction",
                {"functionArn": arn("lambda", "function:test:1")},
            ),
            "LAMBDA_ASYNC": (
                "lambda",
                "lambda:InvokeFunction",
                {"functionArn": arn("lambda", "function:test:1")},
            ),
            "GLUE_ETL_JOB": (
                "glue",
                "glue:StartJobRun",
                {"jobArn": arn("glue", "job/test")},
            ),
            "ECS_RUN_TASK": (
                "ecs",
                "ecs:RunTask",
                {
                    "clusterArn": arn("ecs", "cluster/test"),
                    "taskDefinitionArn": arn("ecs", "task-definition/test:1"),
                    "subnets": ["subnet-test"],
                    "securityGroups": ["sg-test"],
                    "requiredContainers": ["probe"],
                    "passRoleArns": [f"arn:aws:iam::{ACCOUNT}:role/Execution"],
                },
            ),
        }
        for kind, (service, action, target) in cases.items():
            with self.subTest(kind=kind):
                record = binding(handoff(kind, target), ATLAS)
                aws = record["aws"]
                self.assertEqual(aws["credentialRef"], "sts-assume-role")
                self.assertEqual(aws["region"], REGION)
                self.assertEqual(permissions(service, aws)[0]["Action"], action)
                pattern = event_pattern(record)
                if kind == "LAMBDA_SYNC":
                    self.assertIsNone(pattern)
                else:
                    self.assertEqual(pattern["account"], [ACCOUNT])
                    self.assertEqual(pattern["region"], [REGION])

    def test_source_identity_external_id_and_session_policy(self):
        record = binding(
            handoff(
                "AWS_BATCH_JOB",
                {
                    "jobQueueArn": arn("batch", "job-queue/test"),
                    "jobDefinitionArn": arn("batch", "job-definition/test:1"),
                    "computeEnvironmentArn": arn("batch", "compute-environment/test"),
                },
            ),
            ATLAS,
        )
        aws = record["aws"]
        sts = Mock()
        sts.get_caller_identity.return_value = {
            "Account": ATLAS,
            "Arn": f"arn:aws:sts::{ATLAS}:assumed-role/atlas-pilot-batch/task",
        }
        sts.assume_role.return_value = {
            "Credentials": {
                "AccessKeyId": "test",
                "SecretAccessKey": "test",
                "SessionToken": "test",
            }
        }
        ssm = Mock()
        ssm.get_parameter.return_value = {"Parameter": {"Value": "external-test"}}
        batch = Mock()

        with patch(
            "shared.dispatch.boto3.client",
            side_effect=lambda service, **_: {
                "sts": sts,
                "ssm": ssm,
                "batch": batch,
            }[service],
        ) as factory:
            self.assertIs(client("batch", aws, "attempt"), batch)
            ssm.get_parameter.assert_called_once_with(
                Name=aws["externalIdRef"], WithDecryption=True
            )
            options = sts.assume_role.call_args.kwargs
            self.assertEqual(options["RoleArn"], aws["roleArn"])
            self.assertEqual(options["ExternalId"], "external-test")
            self.assertEqual(options["RoleSessionName"], "atlas-attempt")
            self.assertIn(aws["resourceArn"], options["Policy"])
            self.assertEqual(factory.call_args.kwargs["region_name"], REGION)
            self.assertEqual(factory.call_args.kwargs["aws_session_token"], "test")
            sts.get_caller_identity.return_value["Account"] = "000000000000"
            with self.assertRaises(PermissionError):
                client("batch", aws, "attempt")
