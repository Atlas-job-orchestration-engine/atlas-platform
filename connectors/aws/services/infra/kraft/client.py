"""Connect to Atlas Kafka using this team's bundled configuration."""

import argparse
import json
import ssl
import time
import uuid
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient

ROOT = Path(__file__).resolve().parent
CONFIG = json.loads((ROOT / "kafka-config.json").read_text(encoding="utf-8"))
TOPICS = CONFIG["topics"]


def connection():
    return {
        "bootstrap_servers": CONFIG["bootstrap_servers"],
        "security_protocol": CONFIG["security_protocol"],
        "sasl_mechanism": CONFIG["sasl_mechanism"],
        "sasl_plain_username": CONFIG["sasl_plain_username"],
        "sasl_plain_password": CONFIG["sasl_plain_password"],
        "ssl_context": ssl.create_default_context(
            cafile=ROOT / CONFIG["ca_certificate"]
        ),
        "api_version": (3, 9),
    }


def check():
    admin = KafkaAdminClient(**connection(), request_timeout_ms=15000)
    try:
        topics = set(admin.list_topics())
        missing = set(TOPICS.values()) - topics
        if missing:
            raise RuntimeError(
                "Cannot access assigned topic(s): " + ", ".join(sorted(missing))
            )
        for topic in TOPICS.values():
            info = admin.describe_topics([topic])[0]
            if info["error_code"] or not info["partitions"]:
                raise RuntimeError("Topic unavailable: " + topic)
            if any(p["error_code"] or p["leader"] < 0 for p in info["partitions"]):
                raise RuntimeError("Partition unavailable: " + topic)
            print(f"OK: {topic} ({len(info['partitions'])} partitions)")
        print("VPN routing, TLS, SCRAM authentication and topic metadata verified.")
    finally:
        admin.close()


def publish(kind, file):
    payload = json.loads(Path(file).read_text(encoding="utf-8"))
    expected = {"command": "EXECUTION_REQUESTED", "observation": "EXECUTION_OBSERVED"}[
        kind
    ]
    if not isinstance(payload, dict) or payload.get("eventType") != expected:
        raise ValueError("Expected a real " + expected + " JSON record")
    for field in ("tenantId", "jobRunId", "attemptId", "eventId"):
        if not isinstance(payload.get(field), str) or not payload[field].strip():
            raise ValueError("Missing required field: " + field)
    key = (payload["tenantId"] + ":" + payload["jobRunId"]).encode("utf-8")
    producer = KafkaProducer(
        **connection(), acks="all", enable_idempotence=True, max_block_ms=20000
    )
    try:
        receipt = producer.send(
            TOPICS[kind], key=key, value=json.dumps(payload).encode("utf-8")
        ).get(timeout=30)
        print(
            f"Published to {receipt.topic}, partition {receipt.partition}, offset {receipt.offset}"
        )
    finally:
        producer.close(timeout=5)


def consume(kind, seconds, from_beginning):
    # A unique test group avoids changing the connector's production offsets.
    group = CONFIG["consumer_group_prefix"] + "test-" + uuid.uuid4().hex[:10]
    consumer = KafkaConsumer(
        TOPICS[kind],
        **connection(),
        group_id=group,
        auto_offset_reset="earliest" if from_beginning else "latest",
        enable_auto_commit=False,
        max_poll_records=100,
    )
    try:
        print(f"Listening to {TOPICS[kind]} with test group {group}...", flush=True)
        deadline = time.monotonic() + seconds
        ready = False
        count = 0
        while time.monotonic() < deadline:
            records = consumer.poll(timeout_ms=1000)
            if consumer.assignment() and not ready:
                print("Ready. Publish from a second terminal.", flush=True)
                ready = True
            for messages in records.values():
                for record in messages:
                    key = (
                        record.key.decode("utf-8", errors="replace")
                        if record.key
                        else ""
                    )
                    value = (
                        record.value.decode("utf-8", errors="replace")
                        if record.value
                        else ""
                    )
                    print(f"{key}|{value}", flush=True)
                    count += 1
        if not ready:
            raise RuntimeError("Consumer did not obtain a topic assignment")
        print(f"Received {count} record(s).")
    finally:
        consumer.close(autocommit=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser(
        "check", help="Verify VPN, TLS, authentication and topic access"
    )
    send = commands.add_parser("publish")
    send.add_argument("kind", choices=TOPICS)
    send.add_argument("json_file")
    listen = commands.add_parser("consume")
    listen.add_argument("kind", choices=TOPICS)
    listen.add_argument("--seconds", type=int, default=120)
    listen.add_argument("--from-beginning", action="store_true")
    args = parser.parse_args()
    if args.action == "check":
        check()
    elif args.action == "publish":
        publish(args.kind, args.json_file)
    else:
        if args.seconds < 1:
            parser.error("--seconds must be positive")
        consume(args.kind, args.seconds, args.from_beginning)
