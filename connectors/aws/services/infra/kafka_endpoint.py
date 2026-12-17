"""Connection and secret references used by the operator and ECS task definitions."""

import json

from pilot import ACCOUNT, REGION, session

PREFIX = "/atlas/pilot/kafka/password/"
CONNECTION = "/atlas/pilot/kafka/connection"


def registered_connection():
    ssm = session.client("ssm")
    try:
        return json.loads(ssm.get_parameter(Name=CONNECTION)["Parameter"]["Value"])
    except ssm.exceptions.ParameterNotFound:
        return None


def container_settings(container, service, connection):
    managed = {"EXTERNAL", "INTERNAL", "KAFKA_AUTH", "KAFKA_USERNAME", "KAFKA_CA_PEM"}
    env = container.setdefault("environment", [])
    active = {i["name"] for i in env} & {"EXTERNAL", "INTERNAL"}
    values = {k: connection["endpoint"] for k in active}
    values.update(KAFKA_AUTH="SCRAM", KAFKA_USERNAME=service, KAFKA_CA_PEM=connection["ca"])
    container["environment"] = [v for v in env if v["name"] not in managed]
    container["environment"].extend({"name": k, "value": v} for k, v in values.items())
    secret = {
        "name": "KAFKA_PASSWORD",
        "valueFrom": f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{PREFIX}{service}",
    }
    container["secrets"] = [i for i in container.get("secrets", []) if i["name"] != secret["name"]] + [
        secret
    ]
