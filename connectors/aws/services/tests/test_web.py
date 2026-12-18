"""Protect login, session scoping, and registration routing on the HTTPS endpoint."""

import json
import unittest
from unittest.mock import patch

from infra.web import handler


class WebTest(unittest.TestCase):
    origin = "https://atlas.example"
    address = "203.0.113.5"

    def event(self, path="/", method="GET", body="", headers=None, cookies=None, address=None):
        return {
            "rawPath": path,
            "requestContext": {
                "domainName": "atlas.example",
                "http": {"method": method, "sourceIp": address or self.address},
            },
            "headers": headers or {},
            "cookies": cookies or [],
            "body": body,
        }

    def setUp(self):
        self.enterContext(patch.dict("os.environ", ATLAS_BROWSER_IP=self.address + ",2001:db8::1"))
        self.enterContext(
            patch.object(
                handler,
                "credentials",
                return_value=("operator-password", "network-password", "signing-key"),
            )
        )
        self.forward = self.enterContext(
            patch.object(handler, "proxy", return_value=handler.reply(200, "{}"))
        )

    def login(self, password="network-password", address=None, origin=None):
        return handler.run(
            self.event(
                "/login",
                "POST",
                "username=atlas&password=" + password,
                {"origin": origin or self.origin},
                address=address,
            ),
            None,
        )

    def test_network_password_and_session_are_address_bound(self):
        self.assertEqual(handler.run(self.event("/api/jobs"), None)["statusCode"], 401)
        self.assertEqual(handler.run(self.event("/assets/onboarding.md"), None)["statusCode"], 401)
        self.assertEqual(self.login(address="198.51.100.3")["statusCode"], 401)
        self.assertEqual(self.login(origin="https://different.example")["statusCode"], 403)
        self.assertEqual(self.login("wrong")["statusCode"], 401)
        self.assertEqual(self.login("operator-password", "198.51.100.3")["statusCode"], 303)
        self.assertEqual(self.login(address="2001:db8::1")["statusCode"], 303)

        login = self.login()
        self.assertEqual(login["statusCode"], 303)
        self.assertIn("HttpOnly; SameSite=Strict", login["cookies"][0])
        cookie = login["cookies"][0].split(";", 1)[0]
        self.assertEqual(
            handler.run(self.event("/api/jobs", cookies=[cookie]), None)["statusCode"], 200
        )
        self.assertEqual(
            handler.run(self.event("/api/jobs", cookies=[cookie], address="198.51.100.3"), None)[
                "statusCode"
            ],
            401,
        )

    def test_upload_requires_same_origin_and_forwards_handoff(self):
        cookie = self.login()["cookies"][0].split(";", 1)[0]
        headers = {"origin": self.origin, "x-atlas": "1", "content-type": "application/json"}
        handoff = json.dumps({"targetRoleArn": "role", "target": {}, "externalIdRef": "reference"})
        event = self.event("/api/jobs", "POST", handoff, headers, [cookie])
        response = handler.run(event, None)
        self.assertEqual(response["statusCode"], 200)
        self.forward.assert_called_once_with("POST", "/api/jobs", handoff.encode(), "signing-key")
        response = handler.run(
            dict(event, headers={**headers, "origin": "https://different.example"}), None
        )
        self.assertEqual(response["statusCode"], 403)
        self.forward.assert_called_once()
