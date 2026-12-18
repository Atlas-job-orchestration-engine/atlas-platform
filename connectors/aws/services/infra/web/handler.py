"""Authenticated browser access to the existing Mumbai console."""

import base64
import hmac
import http.client
import json
import os
import re
import time
from pathlib import Path
from urllib.parse import parse_qs

import boto3

PREFIX = "/atlas/pilot/edge/"
PUBLIC = Path(__file__).parent / "public"
ASSETS = {
    "/": ("index.html", "text/html"),
    "/assets/app.js": ("app.js", "text/javascript"),
    "/assets/guide.js": ("guide.js", "text/javascript"),
    "/assets/connectors.js": ("connectors.js", "text/javascript"),
    "/assets/style.css": ("style.css", "text/css"),
    "/assets/onboarding.md": ("onboarding.md", "text/plain"),
}
READ_API = re.compile(r"/api/(?:templates|jobs|history|runs/[0-9a-f-]{36})")
WRITE_API = re.compile(r"/api/(?:jobs|preview/[0-9a-f]{32}|produce/[0-9a-f-]{36})")
MAX_BODY = 1024 * 1024
SESSION_SECONDS = 8 * 60 * 60
COOKIE = "__Host-atlas"
cached_credentials = None


def credentials():
    global cached_credentials
    now = time.monotonic()
    if cached_credentials is None or now >= cached_credentials[0]:
        result = boto3.client("ssm").get_parameters(
            Names=[PREFIX + name for name in ("password", "bridge", "browser-password")],
            WithDecryption=True,
        )
        values = {param["Name"]: param["Value"] for param in result["Parameters"]}
        cached_credentials = (
            now + 60,
            values[PREFIX + "password"],
            values.get(PREFIX + "browser-password"),
            values[PREFIX + "bridge"],
        )
    return cached_credentials[1:]


def reply(status, body, content_type="text/plain", **headers):
    return {
        "statusCode": status,
        "headers": {
            "content-type": content_type + "; charset=utf-8",
            "cache-control": "no-store",
            "x-content-type-options": "nosniff",
            "referrer-policy": "same-origin",
            "content-security-policy": (
                "default-src 'self'; object-src 'none'; base-uri 'none'; "
                "frame-ancestors 'none'; form-action 'self'"
            ),
            **headers,
        },
        "body": body,
    }


def error(status, message):
    return reply(status, json.dumps({"error": message}), "application/json")


def login_page(message="", status=200):
    html = Path(__file__).with_name("login.html").read_text()
    return reply(status, html.replace("<!-- login error -->", message), "text/html")


def signed_session(expires, address, key):
    signature = hmac.digest(key.encode(), f"atlas-session/{expires}/{address}".encode(), "sha256")
    return f"{expires}." + signature.hex()


def valid_session(event, address, key):
    for cookie in event.get("cookies") or []:
        name, _, value = cookie.strip().partition("=")
        expires, _, _ = value.partition(".")
        if name == COOKIE and expires.isascii() and expires.isdecimal() and len(expires) <= 12:
            return int(expires) > time.time() and hmac.compare_digest(
                value.encode(), signed_session(expires, address, key).encode()
            )
    return False


def sign_in(event, origin, address):
    headers = event.get("headers") or {}
    body = event.get("body") or ""
    if headers.get("origin") != origin or len(body) > 4096:
        return error(403, "Open the Atlas sign-in page to continue.")
    body = base64.b64decode(body).decode() if event.get("isBase64Encoded") else body
    fields = parse_qs(body)
    supplied = fields.get("password", [""])[0].encode()
    password, browser_password, bridge = credentials()
    matches = hmac.compare_digest(supplied, password.encode())
    if browser_password and hmac.compare_digest(supplied, browser_password.encode()):
        if address in os.getenv("ATLAS_BROWSER_IP", "").split(","):
            matches = True
        else:
            print("Network-scoped sign-in from a different address:", address)
    if fields.get("username") != ["atlas"] or not matches:
        return login_page('<p role="alert">Check your user ID and password.</p>', 401)

    token = signed_session(int(time.time()) + SESSION_SECONDS, address, bridge)
    return {
        **reply(303, "", location="/"),
        "cookies": [f"{COOKIE}={token}; Path=/; Secure; HttpOnly; SameSite=Strict; Max-Age={SESSION_SECONDS}"],
    }


def proxy(method, path, body, bridge):
    origin = http.client.HTTPSConnection(os.environ["ATLAS_API_HOST"], timeout=27)
    headers = {"X-Atlas-Origin": bridge}
    if method == "POST":
        headers.update({"Content-Type": "application/json", "X-Atlas": "1"})
    try:
        origin.request(method, path, body, headers)
        response = origin.getresponse()
        data = response.read(5 * MAX_BODY + 1)
    except (OSError, http.client.HTTPException):
        return error(502, "The Mumbai console is temporarily unavailable.")
    finally:
        origin.close()
    if len(data) > 5 * MAX_BODY:
        return error(502, "The console response is too large.")
    return reply(response.status, data.decode("utf-8", errors="replace"), "application/json")


def run(event, _context):
    headers = event.get("headers") or {}
    context = event["requestContext"]
    method = context["http"]["method"]
    address = context["http"]["sourceIp"]
    path = event["rawPath"]
    origin = "https://" + context["domainName"]
    if method == "GET" and path == "/assets/style.css":
        return reply(200, (PUBLIC / "style.css").read_text(), "text/css")
    if method == "POST" and path == "/login":
        return sign_in(event, origin, address)
    if not event.get("cookies") and not headers.get("authorization"):
        return login_page() if method == "GET" and path == "/" else error(401, "Sign in to Atlas.")

    password, _, bridge = credentials()
    basic = b"Basic " + base64.b64encode(f"atlas:{password}".encode())
    if not (
        valid_session(event, address, bridge)
        or hmac.compare_digest(headers.get("authorization", "").encode(), basic)
    ):
        return login_page() if method == "GET" and path == "/" else error(401, "Sign in to Atlas.")

    if method == "GET" and path in ASSETS:
        file, content_type = ASSETS[path]
        return reply(200, (PUBLIC / file).read_text(), content_type)
    if method == "GET" and READ_API.fullmatch(path):
        return proxy(method, path, None, bridge)
    if method != "POST" or not WRITE_API.fullmatch(path):
        return error(404, "Page not found.")

    if (
        headers.get("origin") != origin
        or headers.get("x-atlas") != "1"
        or headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json"
    ):
        return error(403, "Submit jobs from the Atlas console.")

    body = event.get("body") or ""
    body = base64.b64decode(body) if event.get("isBase64Encoded") else body.encode()
    if len(body) > MAX_BODY:
        return error(413, "The upload exceeds 1 MB.")
    if path == "/api/jobs":
        try:
            json.loads(body)
        except (json.JSONDecodeError, UnicodeError):
            return error(400, "Upload valid JSON.")
    return proxy(method, path, body, bridge)
