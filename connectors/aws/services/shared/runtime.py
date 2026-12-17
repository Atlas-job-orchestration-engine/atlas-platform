import json
import logging
import os
import ssl
import threading
import time

import boto3
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError
from kafka import KafkaConsumer, KafkaProducer
from kafka.sasl.oauth import AbstractTokenProvider

from .contracts import OBSERVED, REGION, encode, key, now

logging.basicConfig(level=logging.WARNING)
local = threading.local()


def table():
    if not hasattr(local, "table"):
        local.table = boto3.resource("dynamodb", region_name=REGION).Table(os.environ["TABLE"])
    return local.table


def put(pk, sk, value):
    try:
        table().put_item(
            Item={"pk": pk, "sk": sk, "body": encode(value), "created": now()},
            ConditionExpression="attribute_not_exists(pk)",
        )
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        return False


def get(pk, sk):
    item = table().get_item(Key={"pk": pk, "sk": sk}, ConsistentRead=True).get("Item")
    return json.loads(item["body"]) if item else None


def rows(pk, prefix=""):
    condition = Key("pk").eq(pk)
    if prefix:
        condition &= Key("sk").begins_with(prefix)
    args = {"KeyConditionExpression": condition, "ConsistentRead": True}
    while True:
        page = table().query(**args)
        for item in page["Items"]:
            yield item["sk"], json.loads(item["body"])
        if "LastEvaluatedKey" not in page:
            break
        args["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def trace(cmd, service, message, **data):
    record = {"time": now(), "service": service, "message": message, **data}
    print(cmd["jobRunId"], service, message, flush=True)
    put("RUN#" + cmd["jobRunId"], "TRACE#" + str(time.time_ns()), record)


class Token(AbstractTokenProvider):
    def token(self):
        return MSKAuthTokenProvider.generate_auth_token(REGION)[0]


def config(cluster):
    common = dict(
        bootstrap_servers=os.environ[cluster].split(","),
        security_protocol="SASL_SSL",
        api_version=(3, 9),
        reconnect_backoff_max_ms=5000,
    )
    mode = os.environ.get("KAFKA_AUTH", "MSK_IAM")
    if mode == "SCRAM":
        return dict(
            common,
            sasl_mechanism="SCRAM-SHA-512",
            sasl_plain_username=os.environ["KAFKA_USERNAME"],
            sasl_plain_password=os.environ["KAFKA_PASSWORD"],
            ssl_context=ssl.create_default_context(cadata=os.environ["KAFKA_CA_PEM"]),
        )
    if mode == "MSK_IAM":
        return dict(common, sasl_mechanism="OAUTHBEARER", sasl_oauth_token_provider=Token())
    raise ValueError("Unsupported KAFKA_AUTH")


def send(cluster, topic, cmd, value):
    if not hasattr(local, cluster):
        setattr(
            local,
            cluster,
            KafkaProducer(**config(cluster), acks="all", enable_idempotence=True, max_block_ms=20000),
        )
    return (
        getattr(local, cluster)
        .send(topic, key=key(cmd).encode(), value=encode(value).encode())
        .get(timeout=30)
    )


def publish(cmd, event):
    send("EXTERNAL", OBSERVED, cmd, event)


def consume(cluster, topic, group, handle):
    client = KafkaConsumer(
        topic,
        **config(cluster),
        group_id="atlas-pilot-" + group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        max_poll_records=1,
    )
    print("Listening", topic, flush=True)
    for record in client:
        try:
            body = json.loads(record.value)
            message_key = record.key.decode()
        except (ValueError, TypeError, AttributeError):
            logging.warning("Malformed record %s %s", record.partition, record.offset)
        else:
            handle(body, message_key)
        client.commit()
