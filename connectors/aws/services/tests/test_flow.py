"""Exercise the service boundary and failure paths without live AWS credentials."""

import json
import os
import unittest
from importlib import import_module
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import Mock, patch

from werkzeug.test import Client

from connector import main as connector
from console import main as console
from observer import main as observer
from shared import dispatch
from shared.contracts import ROUTES, internal, job_id, key, now, request
from shared.target_policy import binding


class FlowTest(unittest.TestCase):
    def setUp(self):
        self.items = {}
        self.published = []
        self.send = Mock(return_value=SimpleNamespace(partition=1, offset=13))
        targets = {
            "batch": {
                "accountId": "123",
                "region": "ap-south-1",
                "resourceArn": "queue",
                "configuration": {"jobDefinitionArn": "definition"},
            },
            "ec2-ssm": {
                "accountId": "123",
                "region": "ap-south-1",
                "resourceArn": "instance/i-demo",
                "configuration": {"documentName": "AWS-RunShellScript"},
            },
        }
        for mode, config in {
            "lambda-sync": {"invocationType": "RequestResponse"},
            "lambda-async": {"invocationType": "Event"},
            "glue": {"jobName": "demo"},
            "ecs": {
                "clusterArn": "cluster",
                "container": "probe",
                "subnets": ["subnet"],
                "securityGroup": "group",
            },
        }.items():
            targets[mode] = {
                "accountId": "123",
                "region": "ap-south-1",
                "resourceArn": "arn-" + mode,
                "configuration": config,
            }
        self.enterContext(patch.dict(os.environ, TARGETS=json.dumps(targets)))
        for module in (connector, console, dispatch, observer):
            for name, func in {
                "get": self.get,
                "put": self.put,
                "rows": self.rows,
                "trace": Mock(),
                "send": self.send,
                "publish": self.publish,
            }.items():
                if hasattr(module, name):
                    self.enterContext(patch.object(module, name, func))
        self.web = console.app.test_client()
        self.jobs = self.web.get("/api/templates").get_json()
        self.post("/api/jobs", self.jobs)
        self.cmd = request(self.jobs[0])

    def get(self, pk, sk):
        return self.items.get((pk, sk))

    def put(self, pk, sk, value):
        if (pk, sk) in self.items:
            return False
        self.items[pk, sk] = value
        return True

    def rows(self, pk, prefix=""):
        return [(k, v) for (p, k), v in self.items.items() if p == pk and k.startswith(prefix)]

    def publish(self, cmd, event):
        self.published.append(event)
        console.observe(event, key(cmd))

    def post(self, url, data):
        return self.web.post(url, json=data, headers={"X-Atlas": "1"})

    def test_gateway_requires_origin_even_with_localhost_header(self):
        client = Client(console.gateway("origin-token"))
        self.assertEqual(client.get("/api/jobs").status_code, 403)
        headers = {"X-Atlas-Origin": "origin-token"}
        self.assertEqual(client.get("/", headers=headers).status_code, 403)
        self.assertEqual(client.get("/api/jobs", headers=headers).status_code, 200)
        self.assertEqual(client.post("/api/jobs", headers=headers, json=self.jobs).status_code, 400)
        self.assertEqual(
            self.web.get("/api/jobs", base_url="https://other.example").status_code, 403
        )

    def test_registration_and_preview(self):
        self.assertEqual(len(self.web.get("/api/jobs").get_json()), 6)
        self.assertEqual(self.post("/api/jobs", self.jobs).status_code, 200)
        self.assertEqual(
            self.post("/api/jobs", dict(self.jobs[0], effectivePriority="CHANGED")).status_code, 400
        )
        for bad in (
            {"aws": {"roleArn": "other"}},
            {"parameters": {"commands": ["override"]}},
            {"secret": "unexpected"},
        ):
            self.assertEqual(self.post("/api/jobs", dict(self.jobs[0], **bad)).status_code, 400)
        self.assertEqual(self.post("/api/preview/unknown", {}).status_code, 404)
        for job in self.jobs:
            preview = self.post("/api/preview/" + job_id(job), {}).get_json()
            cmd = preview["command"]
            self.assertNotIn("aws", cmd)
            url = "/api/produce/" + cmd["jobRunId"]
            self.assertEqual(self.post(url, {}).status_code, 200)
            self.assertEqual(self.post(url, {}).status_code, 409)
            self.send.assert_called_with("EXTERNAL", preview["topic"], cmd, cmd)
        self.assertEqual(self.send.call_count, 6)

    def test_cross_account_handoff_matches_only_the_approved_target(self):
        handoff = {
            "jobType": "AWS_BATCH_JOB",
            "tenantId": "finance",
            "applicationId": "reconciliation",
            "nodeId": "transform",
            "targetRef": "sandbox-batch-events",
            "targetVersion": 1,
            "jobDefinitionVersion": 1,
            "accountId": "123456789012",
            "region": "ap-southeast-2",
            "targetRoleArn": "arn:aws:iam::123456789012:role/AtlasBatchWorkerRole",
            "atlasSourceRoleArn": "arn:aws:iam::117889972903:role/atlas-pilot-batch",
            "externalIdRef": "REPLACE_WITH_ATLAS_BATCH_REGISTRATION_REFERENCE",
            "target": {
                "jobQueueArn": "arn:aws:batch:ap-southeast-2:123456789012:job-queue/test",
                "jobDefinitionArn": "arn:aws:batch:ap-southeast-2:123456789012:job-definition/test:1",
                "computeEnvironmentArn": "arn:aws:batch:ap-southeast-2:123456789012:compute-environment/test",
            },
        }
        self.assertEqual(self.post("/api/jobs", handoff).status_code, 400)
        record = binding(handoff, "117889972903")
        self.put("TARGET", "sandbox-batch-events#1", record)
        self.assertEqual(len(self.web.get("/api/templates").get_json()), 7)
        self.assertEqual(
            self.post("/api/jobs", dict(handoff, targetRoleArn="unapproved")).status_code, 400
        )
        result = self.post("/api/jobs", handoff)
        self.assertEqual(result.status_code, 200)
        identifier = result.get_json()["ids"][0]
        self.assertEqual(self.post("/api/jobs", [handoff]).status_code, 200)
        cmd = self.post("/api/preview/" + identifier, {}).get_json()["command"]
        connector.route(cmd, key(cmd))
        dispatch.dispatch("batch", lambda *_: "sydney-job", cmd, key(cmd))
        detail = {
            "jobId": "sydney-job",
            "jobName": "atlas-" + cmd["attemptId"],
            "jobQueue": handoff["target"]["jobQueueArn"],
            "jobDefinition": handoff["target"]["jobDefinitionArn"],
            "status": "SUCCEEDED",
        }
        event = dict(
            self.event("aws.batch", "Batch Job State Change", detail),
            account=handoff["accountId"],
            region=handoff["region"],
        )
        self.assertTrue(observer.forward(event))
        self.assertEqual(self.published[-1]["executionStatus"], "SUCCEEDED")

    def test_invalid_command_and_missing_job(self):
        connector.route(self.cmd, "wrong-key")
        connector.route(dict(self.cmd, targetRef="missing"), key(self.cmd))
        self.assertEqual(self.published[-1]["evidence"]["reference"], "JOB_NOT_FOUND")
        connector.route(dict(self.cmd, submissionDeadlineAt="2000-01-01T00:00:00Z"), key(self.cmd))
        self.assertEqual(self.published[-1]["evidence"]["reference"], "DEADLINE_EXPIRED")
        self.send.assert_not_called()

    def test_dispatch_isolated_and_idempotent(self):
        for mode, job in zip(ROUTES.values(), self.jobs, strict=True):
            cmd = request(job)
            connector.route(cmd, key(cmd))
            self.send.assert_called_with("INTERNAL", internal(mode), cmd, cmd)
            submit = Mock(return_value=mode + "-id")
            dispatch.dispatch("wrong", submit, cmd, key(cmd))
            submit.assert_not_called()
            for _ in range(2):
                dispatch.dispatch(mode, submit, cmd, key(cmd))
            submit.assert_called_once_with(job["aws"], cmd["attemptId"])
            native = "lambda-async/" + cmd["attemptId"] if mode == "lambda-async" else mode + "-id"
            self.assertEqual(self.get("NATIVE#" + native, "REQUEST"), cmd)

    def adapter(self, mode):
        job = next(j for j in self.jobs if ROUTES[j["jobType"]] == mode)
        cmd = request(job)
        self.put("RUN#" + cmd["jobRunId"], "COMMAND", cmd)
        module = import_module(mode + ".main")
        api = self.enterContext(patch.object(module, "client")).return_value
        return api, cmd, lambda: dispatch.dispatch(mode, module.submit, cmd, key(cmd))

    def event(self, source, kind, detail):
        return {
            "time": now(),
            "source": source,
            "detail-type": kind,
            "id": "event-1",
            "account": "123",
            "region": "ap-south-1",
            "detail": detail,
        }

    def test_lambda_sync_response_and_function_error(self):
        for error in (False, True):
            api, cmd, invoke = self.adapter("lambda-sync")
            body = {"attemptId": cmd["attemptId"], "requestId": "r1"}
            response = {
                "StatusCode": 200,
                "ResponseMetadata": {"RequestId": "r1"},
                "Payload": BytesIO(json.dumps(body).encode()),
            }
            if error:
                response["FunctionError"] = "Unhandled"
            api.invoke.return_value = response
            invoke()
            invoke()
            api.invoke.assert_called_once()
            self.assertEqual(api.invoke.call_args.kwargs["InvocationType"], "RequestResponse")
            self.assertEqual(
                self.published[-1]["executionStatus"], "FAILED" if error else "SUCCEEDED"
            )
            self.assertEqual(self.published[-1]["observationSequence"], 2)

    def test_async_destination_only_completes_matching_attempt(self):
        for success in (True, False):
            api, cmd, invoke = self.adapter("lambda-async")
            api.invoke.return_value = {
                "StatusCode": 202,
                "ResponseMetadata": {"RequestId": "invoke"},
            }
            invoke()
            self.assertEqual(api.invoke.call_args.kwargs["InvocationType"], "Event")
            self.assertEqual(self.published[-1]["executionStatus"], "SUBMITTED")
            detail = {
                "requestPayload": {"attemptId": "other"},
                "responseContext": {},
                "requestContext": {
                    "requestId": "execution",
                    "functionArn": "arn-lambda-async:$LATEST",
                    "condition": "Success" if success else "RetriesExhausted",
                },
            }
            event = self.event(
                "lambda",
                "Lambda Function Invocation Result - " + ("Success" if success else "Failure"),
                detail,
            )
            self.assertFalse(observer.forward(event))
            detail["requestPayload"]["attemptId"] = cmd["attemptId"]
            self.assertTrue(observer.forward(event))
            self.assertEqual(
                self.published[-1]["executionStatus"], "SUCCEEDED" if success else "FAILED"
            )

    def test_glue_completion(self):
        api, cmd, invoke = self.adapter("glue")
        api.start_job_run.return_value = {"JobRunId": "jr_test"}
        invoke()
        api.start_job_run.assert_called_once_with(
            JobName="demo", Arguments={"--atlas_attempt": cmd["attemptId"]}
        )
        event = self.event(
            "aws.glue",
            "Glue Job State Change",
            {"jobName": "demo", "jobRunId": "jr_test", "state": "SUCCEEDED"},
        )
        self.assertTrue(observer.forward(event))
        self.assertEqual(self.published[-1]["executionStatus"], "SUCCEEDED")

    def test_task_response_and_container_exit(self):
        api, cmd, invoke = self.adapter("ecs")
        api.run_task.return_value = {"tasks": [], "failures": [{"reason": "Capacity"}]}
        invoke()
        self.assertEqual(self.published[-1]["executionStatus"], "FAILED")
        for code in (0, 1, None):
            api, cmd, invoke = self.adapter("ecs")
            native = "task-" + str(code)
            api.run_task.return_value = {"tasks": [{"taskArn": native}]}
            invoke()
            self.assertEqual(api.run_task.call_args.kwargs["clientToken"], cmd["attemptId"])
            detail = {
                "clusterArn": "cluster",
                "taskDefinitionArn": "arn-ecs",
                "taskArn": native,
                "startedBy": cmd["attemptId"],
                "version": 9,
                "lastStatus": "STOPPED",
                "stopCode": "EssentialContainerExited",
                "containers": [{"name": "probe", "exitCode": code}],
            }
            self.assertTrue(
                observer.forward(self.event("aws.ecs", "ECS Task State Change", detail))
            )
            self.assertEqual(
                self.published[-1]["executionStatus"], "SUCCEEDED" if code == 0 else "FAILED"
            )

    def test_event_race_redelivery_and_identity(self):
        cmd = self.cmd
        event = {
            "id": "source-1",
            "time": now(),
            "account": "123",
            "region": "ap-south-1",
            "source": "aws.batch",
            "detail-type": "Batch Job State Change",
            "detail": {
                "jobQueue": "queue",
                "jobDefinition": "definition",
                "jobName": "atlas-" + cmd["attemptId"],
                "jobId": "batch-task",
                "status": "RUNNING",
            },
        }
        self.assertFalse(observer.forward(event))
        self.put("RUN#" + cmd["jobRunId"], "COMMAND", cmd)
        dispatch.dispatch("batch", lambda *_: "batch-task", cmd, key(cmd))
        with self.assertRaises(ValueError):
            observer.forward(dict(event, account="wrong"))
        self.assertTrue(observer.forward(event))
        self.assertTrue(observer.forward(event))
        terminal = dict(event, id="source-2", detail=dict(event["detail"], status="SUCCEEDED"))
        self.assertTrue(observer.forward(terminal))
        self.assertTrue(observer.forward(dict(event, id="late")))
        self.assertEqual(
            [e["executionStatus"] for e in self.published], ["SUBMITTED", "RUNNING", "SUCCEEDED"]
        )
        console.observe(dict(self.published[-1], eventId="unrelated", attemptId="wrong"), key(cmd))
        self.assertEqual(len(self.rows("RUN#" + cmd["jobRunId"], "TRACE#")), 3)

    def test_retry_after_ack_failure(self):
        cmd = self.cmd
        submit = Mock(return_value="native")
        with (
            patch.object(dispatch, "publish", side_effect=TimeoutError),
            self.assertRaises(TimeoutError),
        ):
            dispatch.dispatch("batch", submit, cmd, key(cmd))
        dispatch.dispatch("batch", submit, cmd, key(cmd))
        submit.assert_called_once()
        self.assertEqual(self.published[-1]["executionStatus"], "SUBMITTED")
