# Connect a team client to shared Atlas Kafka

The Atlas demo uses one private Apache Kafka broker in Mumbai (`ap-south-1`) on the Atlas VPC.

| Setting | Value |
| --- | --- |
| Bootstrap server | `172.31.65.223:9098` |
| Protocol | `SASL_SSL` |
| SASL mechanism | `SCRAM-SHA-512` |
| Authentication | An Atlas-issued Kafka username and password, plus the Atlas broker CA certificate for TLS verification |
| Publish AWS execution requests | `atlas.execution.command.aws.v1` |
| Consume AWS observations | `atlas.execution.observed.aws.v1` |
| Key and value | UTF-8 `tenantId:jobRunId` and UTF-8 JSON schema version 1 |
| Topic layout | Three partitions and one replica per topic |

The six `atlas.internal.aws.*` topics are on the same broker. Kafka ACLs restrict them to the corresponding adapter and connector identities. The broker has a single replica and a 72-hour or size-based retention limit. Broker outages pause Kafka traffic for all adapters.

## 1. Request network and client access

Send the Atlas operator your team and environment, source VPC and client subnet IDs or private network ranges, client security group, requested topics, publish/consume operations and intended consumer group name. The operator provisions a named SCRAM principal and ACLs, shares the password through an approved secret store, and provides the CA PEM certificate. The Atlas VPC is `vpc-0fda4f7ffdb5253cd`. Traffic must reach the broker's private IP over TCP 9098. A client outside this VPC needs an approved private route. The web console's SSM tunnel serves HTTP only.

Kafka ACLs apply at topic and group level. A reader of the shared observation topic may see multiple tenants' records. A publisher can supply any tenant key to the shared command topic. Use the shared topics only for approved trusted integrations. Teams needing tenant-level isolation require a tenant-authorizing gateway or isolated topics.

## 2. Publish and consume with Python

Run from a host with broker access and the approved IAM identity. Store the approved SCRAM username and password in your workload secret store. The example reads them from the environment. Save the CA certificate to a PEM file so the connection verifies the broker identity.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install kafka-python==2.3.3
export ATLAS_KAFKA_BOOTSTRAP='172.31.65.223:9098'
export ATLAS_KAFKA_GROUP='atlas-team-TEAM-smoke'
export ATLAS_KAFKA_CA_FILE='/path/to/atlas-kafka-ca.pem'
export ATLAS_KAFKA_USERNAME='TEAM_USERNAME'
# Inject ATLAS_KAFKA_PASSWORD from the workload secret store.
```

Before publishing, ask Atlas for an approved registered pilot job. With the private console tunnel open, use `./atlas jobs` and `./atlas preview JOB_ID > command.json` from `connectors/aws/services`. The preview includes the real topic, key and command. Create it close to publishing time because it has a submission deadline. Do not also call `./atlas run` or click **Produce command** for this smoke execution. A direct Kafka send can launch real, billable work. Follow it using the observation consumer below since direct Kafka sends do not create a console history entry. [Pilot console and CLI](../services/README.md)

Save as `kafka_example.py`:

```python
import argparse
import json
import os
from datetime import datetime, timezone
import ssl
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer

COMMAND = "atlas.execution.command.aws.v1"
OBSERVED = "atlas.execution.observed.aws.v1"


def config():
    return {
        "bootstrap_servers": os.environ["ATLAS_KAFKA_BOOTSTRAP"].split(","),
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "SCRAM-SHA-512",
        "sasl_plain_username": os.environ["ATLAS_KAFKA_USERNAME"],
        "sasl_plain_password": os.environ["ATLAS_KAFKA_PASSWORD"],
        "ssl_context": ssl.create_default_context(cafile=os.environ["ATLAS_KAFKA_CA_FILE"]),
        "api_version": (3, 9),
    }


def publish(preview_file):
    draft = json.loads(Path(preview_file).read_text())
    command = draft["command"]
    key = command["tenantId"] + ":" + command["jobRunId"]
    if draft["topic"] != COMMAND or draft["key"] != key:
        raise ValueError("Use an Atlas AWS command preview with its original key")
    if datetime.now(timezone.utc) >= datetime.fromisoformat(command["submissionDeadlineAt"]):
        raise ValueError("Preview expired. Generate a fresh preview")
    producer = KafkaProducer(**config(), acks="all", enable_idempotence=True, max_block_ms=20000)
    try:
        print("Publishing run", command["jobRunId"], flush=True)
        receipt = producer.send(
            COMMAND, key=key.encode(), value=json.dumps(command).encode()
        ).get(timeout=30)
        print("Accepted at partition", receipt.partition, "offset", receipt.offset)
    finally:
        producer.close(timeout=5)


def consume():
    consumer = KafkaConsumer(
        OBSERVED, **config(), group_id=os.environ["ATLAS_KAFKA_GROUP"],
        auto_offset_reset="earliest", enable_auto_commit=False, max_poll_records=1,
    )
    try:
        for record in consumer:
            event = json.loads(record.value)
            print(record.key.decode(), event["jobRunId"], event["attemptId"],
                  event["executionStatus"], event["nativeExecutionId"], flush=True)
            consumer.commit()
    finally:
        consumer.close(autocommit=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("publish").add_argument("preview_file")
    commands.add_parser("consume")
    args = parser.parse_args()
    if args.action == "publish":
        publish(args.preview_file)
    else:
        consume()
```

Start the consumer in one terminal. Publish from another terminal with the same approved credentials and bootstrap settings.

```sh
python kafka_example.py consume
python kafka_example.py publish command.json
```

A broker acknowledgment confirms Kafka accepted the command. Find the observation with the same run and attempt IDs. `SUBMITTED` means AWS acknowledged the job. Wait for a terminal observation such as `SUCCEEDED` or `FAILED`. If the send times out, reconcile the printed run ID and attempt before creating another preview. Each fresh preview creates a new attempt and can start new AWS work. For application consumers, commit after processing and deduplicate with `eventId`. Use a distinct authorized group for each subscriber that needs all observations, or share a group among replicas of one subscriber. `earliest` replays retained records with a fresh group.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Broker timeout or DNS failure | Reach the advertised private IP on TCP 9098. Check the private route, both sides' security groups and network ACLs |
| SASL authentication failure | Check the SCRAM username and current password. Confirm the Atlas CA is trusted, the broker IP matches the certificate and the protocol is SASL_SSL |
| Topic or group authorization failure | Compare the topic and group name to the ACLs for your SCRAM principal |
| `JOB_NOT_FOUND` | Check that the exact job reference and versions are registered for the tenant |
| No matching observation | Check the key, schema, deadline and route. Confirm the consumer group is your own and filter by `jobRunId` and `attemptId` |
