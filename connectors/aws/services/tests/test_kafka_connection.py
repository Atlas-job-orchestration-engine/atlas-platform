import os
import unittest
from unittest.mock import patch

from shared.runtime import config


class KafkaConnectionTest(unittest.TestCase):
    def test_scram_uses_verified_tls(self):
        env = {
            "KAFKA_AUTH": "SCRAM",
            "EXTERNAL": "172.31.65.223:9098",
            "KAFKA_USERNAME": "console",
            "KAFKA_PASSWORD": "test-only",
            "KAFKA_CA_PEM": "test-ca",
        }
        with patch.dict(os.environ, env, clear=True):
            with patch("shared.runtime.ssl.create_default_context") as tls:
                settings = config("EXTERNAL")
        tls.assert_called_once_with(cadata="test-ca")
        self.assertIs(settings["ssl_context"], tls.return_value)
        self.assertEqual(settings["bootstrap_servers"], ["172.31.65.223:9098"])
        self.assertEqual(settings["security_protocol"], "SASL_SSL")
        self.assertEqual(settings["sasl_mechanism"], "SCRAM-SHA-512")
        self.assertNotIn("sasl_oauth_token_provider", settings)

    def test_old_tasks_can_use_iam_during_migration(self):
        with patch.dict(os.environ, {"EXTERNAL": "private.example:9098"}, clear=True):
            settings = config("EXTERNAL")
        self.assertEqual(settings["sasl_mechanism"], "OAUTHBEARER")
        self.assertNotIn("sasl_plain_password", settings)
