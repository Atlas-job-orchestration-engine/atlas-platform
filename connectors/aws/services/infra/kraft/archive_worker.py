"""Export retained Kafka records from both clusters. Runs as a scoped one-shot ECS task."""

import base64
import gzip
import json
import os
import tempfile
import time

import boto3
from kafka import KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient

from shared.runtime import config

GROUPS = {
    "EXTERNAL": {
        "atlas-pilot-connector": "atlas.execution.command.aws.v1",
        "atlas-pilot-console": "atlas.execution.observed.aws.v1",
    },
    "INTERNAL": {
        "atlas-pilot-" + name: "atlas.internal.aws." + name + ".v1"
        for name in ("batch", "ec2-ssm", "lambda-sync", "lambda-async", "glue", "ecs")
    },
}


def snapshot(cluster, topics, writer):
    connection = config(cluster)
    consumer = KafkaConsumer(**connection, enable_auto_commit=False)
    admin = KafkaAdminClient(**connection)
    partitions = [
        TopicPartition(topic, p)
        for topic in topics
        for p in sorted(consumer.partitions_for_topic(topic) or [])
    ]
    if {p.topic for p in partitions} != set(topics):
        raise RuntimeError("Missing topic metadata")
    first = consumer.beginning_offsets(partitions)
    last = consumer.end_offsets(partitions)
    groups = dict(admin.list_consumer_groups())
    pending = []
    for group, topic in GROUPS[cluster].items():
        scope = [p for p in partitions if p.topic == topic]
        committed = admin.list_consumer_group_offsets(group, partitions=scope)
        pending.extend(
            [
                group,
                p.topic,
                p.partition,
                max(0, last[p] - max(first[p], committed[p].offset if p in committed else -1)),
            ]
            for p in scope
        )
    if writer:

        def field(value):
            return base64.b64encode(value).decode() if value is not None else None

        active = [p for p in partitions if first[p] < last[p]]
        if active:
            consumer.assign(active)
            for p in active:
                consumer.seek(p, first[p])
            deadline = time.monotonic() + 240
            while active:
                for p, records in consumer.poll(timeout_ms=1000, max_records=1000).items():
                    for r in records:
                        if r.offset < last[p]:
                            item = {
                                "cluster": cluster,
                                "topic": r.topic,
                                "partition": r.partition,
                                "offset": r.offset,
                                "timestamp": r.timestamp,
                                "key": field(r.key),
                                "value": field(r.value),
                                "headers": [[k, field(v)] for k, v in r.headers],
                            }
                            writer.write((json.dumps(item, separators=(",", ":")) + "\n").encode())
                done = [p for p in active if consumer.position(p) >= last[p]]
                consumer.pause(*done)
                active = [p for p in active if p not in done]
                if time.monotonic() > deadline:
                    raise TimeoutError("Export exceeded its time budget")
    consumer.close()
    admin.close()
    return {
        "groups": sorted(groups),
        "lag": pending,
        "partitions": [[p.topic, p.partition, first[p], last[p]] for p in partitions],
    }


def main():
    topology = json.loads(os.environ["ATL_ARCHIVE_TOPICS"])
    bucket = os.environ["ATL_ARCHIVE_BUCKET"]
    prefix = os.environ["ATL_ARCHIVE_PREFIX"]
    meta = {}
    s3 = boto3.client("s3")
    with tempfile.TemporaryFile() as archive:
        writer = (
            gzip.GzipFile(fileobj=archive, mode="wb")
            if os.environ["ATL_ARCHIVE_MODE"] == "export"
            else None
        )
        for cluster, topics in topology.items():
            meta[cluster] = snapshot(cluster, topics, writer)
        if writer:
            writer.close()
            archive.seek(0)
            s3.upload_fileobj(
                archive,
                bucket,
                prefix + "/records.jsonl.gz",
                ExtraArgs={"ServerSideEncryption": "AES256"},
            )
    s3.put_object(
        Bucket=bucket,
        Key=prefix + "/offsets.json",
        Body=json.dumps(meta).encode(),
        ServerSideEncryption="AES256",
    )
    print("Wrote archive manifest", prefix, flush=True)


if __name__ == "__main__":
    main()
