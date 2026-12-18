"""Export a private team VPN and Kafka ZIP using current Parameter Store credentials."""

import argparse
import configparser
import json
import os
import re
import ssl
import zipfile
from pathlib import Path

from broker import instance
from kafka_endpoint import registered_connection
from kraft.team_config import TEAM_PARAMETERS, TEAMS, username
from pilot import INSTANCE, session

os.umask(0o077)
source = Path(__file__).resolve().parent
ssm = session.client("ssm")
ec2 = session.client("ec2")


def parameter(name, confidential=False):
    return ssm.get_parameter(Name=name, WithDecryption=confidential)["Parameter"][
        "Value"
    ]


def make_readme(team, command, observed, gateway, bootstrap):
    return f"""# Atlas Kafka | {team.title()}

**Contains your team's private WireGuard key and Kafka password. Share only with the intended teammate.**

## Connect and check

1. Extract this ZIP into a private folder. Keep all files together.
2. Install WireGuard from https://www.wireguard.com/install/.
3. Import `atlaswg.conf` as a tunnel and activate it. Each profile is for one active device.
4. Open a terminal in this extracted folder. Install Python 3.11 or later, then run:

```sh
python -m pip install -r requirements.txt
python kafka_client.py check
```

On macOS/Linux use `python3` instead of `python` if needed. The check verifies routing, TLS, authentication and assigned topic metadata. It does not submit a job.

## Application settings

| Setting | Value |
| --- | --- |
| WireGuard gateway | `{gateway}:51820/UDP` |
| Kafka | `{bootstrap}` |
| TLS/SASL | `SASL_SSL`, `SCRAM-SHA-512` |
| Username | `atlas-team-{team}` |
| Password | Read from the included Kafka config |
| Consumer group | `atlas-team-{team}-worker` |
| Command topic | `{command}` |
| Observation topic | `{observed}` |

Java and Kafka CLI users can load `client.properties`. Set an absolute path to `atlas-kafka-ca.pem` in your application if it runs from a different directory. Python users can use `kafka-config.json` and the connection settings in `kafka_client.py`. Use the same bootstrap server and CA with other client libraries. Pass the included password through your application's secret store.

## Send and watch a test execution

Start your connector using the command and observation topics above. In one terminal, run:

```sh
python kafka_client.py consume observation
```

Wait for **Ready**, and from a second terminal publish a valid registered Atlas test command:

```sh
python kafka_client.py publish command command.json
```

Your connector consumes the command and publishes its observations. Match the run and attempt IDs in the first terminal. For an observation producer or command listener, use:

```sh
python kafka_client.py consume command
python kafka_client.py publish observation observation.json
```

Run those operations in separate terminals as needed. Use actual contract-compliant development job JSON. The tool derives the Kafka record key from tenantId and jobRunId, and test consumers use unique groups instead of changing the connector's offsets. Add `--from-beginning` to replay retained records within your team topic.

The gateway only permits Kafka traffic. If WireGuard cannot establish a handshake, confirm UDP 51820 is allowed by your current network. Contact the Atlas owner if the endpoint or credentials change, or if your team needs another device profile.
"""


def member(name, body):
    # Regular owner-readable/writable members across ZIP extraction tools.
    item = zipfile.ZipInfo(name)
    item.create_system = 3
    item.external_attr = 0o100600 << 16
    return item, body.encode("utf-8") if isinstance(body, str) else body


def export(output, selected):
    output = output.resolve()
    # A ZIP contains plaintext team credentials, so keep it outside source control.
    platform = source.parents[4]
    if output.is_relative_to(platform):
        raise ValueError("Choose a private output directory outside the workspace")
    output.mkdir(mode=0o700, parents=True, exist_ok=True)
    output.chmod(0o700)
    gateway_instance = ec2.describe_instances(InstanceIds=[INSTANCE])["Reservations"][
        0
    ]["Instances"][0]
    address = ec2.describe_addresses(
        Filters=[{"Name": "instance-id", "Values": [INSTANCE]}]
    )["Addresses"]
    if (
        len(address) != 1
        or address[0]["PublicIp"] != gateway_instance["PublicIpAddress"]
    ):
        raise RuntimeError("The gateway does not have a reserved Elastic IP")
    gateway = address[0]["PublicIp"]
    broker = instance()
    registered = registered_connection()
    if not broker or registered["endpoint"] != broker["PrivateIpAddress"] + ":9098":
        raise RuntimeError("Private broker registration mismatch")
    bootstrap = registered["endpoint"]
    ca = registered["ca"]
    ssl.create_default_context(cadata=ca)
    for team in selected:
        command, observed = TEAMS[team]
        path = TEAM_PARAMETERS + team
        wireguard = parameter(path + "/wireguard", True).strip() + "\n"
        password = parameter(path + "/password", True)
        profile = configparser.ConfigParser(interpolation=None)
        profile.read_string(wireguard)
        if (
            profile["Peer"]["Endpoint"] != gateway + ":51820"
            or profile["Peer"]["AllowedIPs"] != broker["PrivateIpAddress"] + "/32"
        ):
            raise RuntimeError(f"Stale VPN profile for {team}; reconcile vpn.py first")
        if not re.fullmatch(r"[A-Za-z0-9_-]+", password):
            raise ValueError("Unexpected generated SCRAM password format")
        principal = username(team)
        config = {
            "team": team,
            "bootstrap_servers": [bootstrap],
            "security_protocol": "SASL_SSL",
            "sasl_mechanism": "SCRAM-SHA-512",
            "sasl_plain_username": principal,
            "sasl_plain_password": password,
            "ca_certificate": "atlas-kafka-ca.pem",
            "worker_consumer_group": principal + "-worker",
            "consumer_group_prefix": principal + "-",
            "topics": {"command": command, "observation": observed},
        }
        properties = f"""bootstrap.servers={bootstrap}
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="{principal}" password="{password}";
ssl.truststore.type=PEM
ssl.truststore.location=atlas-kafka-ca.pem
ssl.endpoint.identification.algorithm=https
group.id={principal}-worker
enable.auto.commit=false
acks=all
"""
        bundle = output / f"atlas-{team}-connection.zip"
        temporary = bundle.with_suffix(".tmp")
        try:
            with zipfile.ZipFile(
                temporary, "w", compression=zipfile.ZIP_DEFLATED
            ) as archive:
                for entry, body in {
                    "atlaswg.conf": wireguard,
                    "kafka-config.json": json.dumps(config, indent=2) + "\n",
                    "client.properties": properties,
                    "atlas-kafka-ca.pem": ca.strip() + "\n",
                    "kafka_client.py": (source / "client.py").read_bytes(),
                    "requirements.txt": "kafka-python==2.3.3\n",
                    "README.md": make_readme(
                        team, command, observed, gateway, bootstrap
                    ),
                }.items():
                    item, contents = member(entry, body)
                    archive.writestr(item, contents, compress_type=zipfile.ZIP_DEFLATED)
            temporary.chmod(0o600)
            with zipfile.ZipFile(temporary) as archive:
                if archive.testzip() is not None or len(archive.namelist()) != 7:
                    raise RuntimeError("Invalid export archive")
            os.replace(temporary, bundle)
        finally:
            if temporary.exists():
                temporary.unlink()
        print(f"Private bundle: {bundle}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument(
        "--team",
        choices=TEAMS,
        action="append",
        help="Select one or more teams; all by default",
    )
    args = parser.parse_args()
    export(args.output, args.team or list(TEAMS))
