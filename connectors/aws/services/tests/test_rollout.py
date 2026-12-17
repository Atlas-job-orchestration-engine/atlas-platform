import unittest
from unittest.mock import Mock

from infra.rollout import wait_for_release


def state(phase, revision="worker:2"):
    return {
        "worker": {
            "taskDefinition": revision,
            "runningCount": 1,
            "desiredCount": 1,
            "pendingCount": 0,
            "deployments": [{"taskDefinition": revision, "status": "PRIMARY", "rolloutState": phase}],
        }
    }


class RolloutTest(unittest.TestCase):
    def test_running_count_precedes_completion(self):
        describe = Mock(side_effect=[state("IN_PROGRESS"), state("COMPLETED")])
        wait_for_release(describe, {"worker": "worker:2"}, attempts=2, delay=0)
        self.assertEqual(describe.call_count, 2)

    def test_rollback_is_not_success(self):
        with self.assertRaises(TimeoutError):
            wait_for_release(
                Mock(return_value=state("COMPLETED", "worker:1")),
                {"worker": "worker:2"},
                attempts=1,
                delay=0,
            )
        with self.assertRaises(RuntimeError):
            wait_for_release(
                Mock(return_value=state("FAILED")), {"worker": "worker:2"}, attempts=1, delay=0
            )
