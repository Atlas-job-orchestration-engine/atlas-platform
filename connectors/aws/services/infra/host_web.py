"""Deploy the pay-per-request HTTPS entry point for the Mumbai pilot."""

import base64
import hashlib
import io
import ipaddress
import json
import os
import time
import zipfile
from pathlib import Path
from urllib.parse import urlsplit

from pilot import ACCOUNT, NAME, REGION, allow, logs, role, session, tags

ROOT = Path(__file__).resolve().parents[1]
FUNCTION = NAME + "-web"
LOG_GROUP = "/aws/lambda/" + FUNCTION


def archive():
    files = {
        "handler.py": ROOT / "infra/web/handler.py",
        "login.html": ROOT / "infra/web/login.html",
        "public/onboarding.md": ROOT.parent / "docs/cross-account-onboarding.md",
        **{
            "public/" + name: ROOT / "console/public" / name
            for name in ("index.html", "app.js", "style.css", "guide.js", "connectors.js")
        },
    }
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w", zipfile.ZIP_DEFLATED) as output:
        for name, source in files.items():
            output.writestr(name, source.read_bytes())
    return stream.getvalue()


def execution_role():
    try:
        logs.create_log_group(logGroupName=LOG_GROUP, tags=tags)
    except logs.exceptions.ResourceAlreadyExistsException:
        pass
    logs.put_retention_policy(logGroupName=LOG_GROUP, retentionInDays=14)
    parameter = f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter/atlas/pilot/edge/"
    log_streams = f"arn:aws:logs:{REGION}:{ACCOUNT}:log-group:{LOG_GROUP}:*"
    return role(
        "web",
        [
            allow(
                "ssm:GetParameters",
                [parameter + name for name in ("password", "bridge", "browser-password")],
            ),
            allow(["logs:CreateLogStream", "logs:PutLogEvents"], log_streams),
        ],
        "lambda",
    )


def deploy():
    api = session.client("apigatewayv2")
    origin = next(
        item["ApiEndpoint"]
        for page in api.get_paginator("get_apis").paginate()
        for item in page["Items"]
        if item["Name"] == FUNCTION
    )
    client = session.client("lambda")
    try:
        existing = client.get_function(FunctionName=FUNCTION)
    except client.exceptions.ResourceNotFoundException:
        existing = None

    identity = f"arn:aws:iam::{ACCOUNT}:role/{FUNCTION}"
    if existing and (
        existing["Configuration"]["Role"] != identity
        or not tags.items() <= existing.get("Tags", {}).items()
    ):
        raise RuntimeError("The existing Lambda is outside Atlas pilot ownership.")

    variables = {"ATLAS_API_HOST": urlsplit(origin).hostname}
    browser_ip = os.getenv("ATLAS_BROWSER_IP", "")
    if not browser_ip and existing:
        browser_ip = existing["Configuration"].get("Environment", {}).get("Variables", {}).get(
            "ATLAS_BROWSER_IP", ""
        )
    if browser_ip:
        variables["ATLAS_BROWSER_IP"] = ",".join(
            str(ipaddress.ip_address(address.strip())) for address in browser_ip.split(",")
        )
    config = {
        "Role": execution_role(),
        "Runtime": "python3.12",
        "Handler": "handler.run",
        "Timeout": 29,
        "MemorySize": 128,
        "Environment": {"Variables": variables},
    }
    package = archive()
    if existing:
        current = existing["Configuration"]
        config_changed = any(
            current.get(key) != value for key, value in config.items() if key != "Environment"
        ) or current.get("Environment", {}).get("Variables") != config["Environment"]["Variables"]
        if config_changed:
            client.update_function_configuration(FunctionName=FUNCTION, **config)
            client.get_waiter("function_updated_v2").wait(FunctionName=FUNCTION)
        if current["CodeSha256"] != base64.b64encode(hashlib.sha256(package).digest()).decode():
            client.update_function_code(FunctionName=FUNCTION, ZipFile=package)
            client.get_waiter("function_updated_v2").wait(FunctionName=FUNCTION)
    else:
        for attempt in range(12):
            try:
                client.create_function(
                    FunctionName=FUNCTION,
                    Code={"ZipFile": package},
                    Architectures=["arm64"],
                    Tags=tags,
                    **config,
                )
                break
            except client.exceptions.InvalidParameterValueException as exc:
                if "cannot be assumed" not in str(exc) or attempt == 11:
                    raise
                time.sleep(3)
        client.get_waiter("function_active_v2").wait(FunctionName=FUNCTION)

    client.put_function_concurrency(FunctionName=FUNCTION, ReservedConcurrentExecutions=5)
    try:
        url = client.get_function_url_config(FunctionName=FUNCTION)
        if url["AuthType"] != "NONE":
            raise RuntimeError("Unexpected existing function URL configuration.")
    except client.exceptions.ResourceNotFoundException:
        url = client.create_function_url_config(FunctionName=FUNCTION, AuthType="NONE")
    try:
        policy = json.loads(client.get_policy(FunctionName=FUNCTION)["Policy"])
        statements = {item["Sid"] for item in policy["Statement"]}
    except client.exceptions.ResourceNotFoundException:
        statements = set()
    for name, action, condition in (
        ("BrowserUrl", "lambda:InvokeFunctionUrl", {"FunctionUrlAuthType": "NONE"}),
        ("BrowserInvoke", "lambda:InvokeFunction", {"InvokedViaFunctionUrl": True}),
    ):
        if name not in statements:
            client.add_permission(
                FunctionName=FUNCTION, StatementId=name, Action=action, Principal="*", **condition
            )
    print("Atlas console:", url["FunctionUrl"], flush=True)


if __name__ == "__main__":
    deploy()
