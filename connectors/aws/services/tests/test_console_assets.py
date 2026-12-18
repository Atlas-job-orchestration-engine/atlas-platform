"""Keep the browser samples and the actual approved target contracts in sync."""

import json
import shutil
import subprocess
import unittest
from pathlib import Path

from console.main import app
from shared.contracts import ROUTES
from shared.target_policy import binding, event_pattern, permissions

ROOT = Path(__file__).resolve().parents[1]


class ConsoleAssetsTest(unittest.TestCase):
    def test_onboarding_guide_is_served(self):
        with app.test_client() as client:
            with client.get("/assets/onboarding.md") as response:
                self.assertEqual(response.status_code, 200)
                self.assertIn(b"Atlas AWS cross-account job onboarding", response.data)
                self.assertIn(b"AtlasEventForwarderRole", response.data)

    @unittest.skipUnless(shutil.which("node"), "Node is required to validate browser sample JSON")
    def test_onboarding_samples_match_all_connector_policies(self):
        script = """
        global.window = {};
        require('./console/public/connectors.js');
        const {catalog, sample} = window.atlasConnectors;
        console.log(JSON.stringify(Object.keys(catalog).map(sample)));
        """
        result = subprocess.check_output(["node", "-e", script], cwd=ROOT, text=True)
        samples = json.loads(result)
        self.assertEqual({item["handoff"]["jobType"] for item in samples}, set(ROUTES))

        for item in samples:
            handoff = item["handoff"]
            kind = handoff["jobType"]
            with self.subTest(connector=kind):
                approved = binding(handoff, "117889972903")
                mode = ROUTES[kind]
                service = {
                    "ec2-ssm": "ssm",
                    "lambda-sync": "lambda",
                    "lambda-async": "lambda",
                }.get(mode, mode)
                self.assertEqual(
                    item["permissions"]["Statement"], permissions(service, approved["aws"])
                )
                self.assertEqual(item["event"], event_pattern(approved))
                self.assertEqual(
                    item["trust"]["Statement"][0]["Principal"]["AWS"], handoff["atlasSourceRoleArn"]
                )
