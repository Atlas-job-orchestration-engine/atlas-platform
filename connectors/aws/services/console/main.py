import hmac
import logging
import os
import threading
from pathlib import Path

import boto3
from flask import Flask, jsonify, request, send_from_directory
from waitress import serve
from werkzeug.wrappers import Response

from shared.contracts import (
    COMMAND,
    OBSERVED,
    ROUTES,
    expired,
    job_id,
    key,
    normalize_job,
    now,
    target,
    template,
    validate_job,
)
from shared.contracts import request as make_command
from shared.runtime import consume, get, put, rows, send, trace

app = Flask(__name__, static_folder="public", static_url_path="/assets")
app.config["MAX_CONTENT_LENGTH"] = 1024 * 1024


@app.before_request
def private_client():
    if request.host.split(":")[0] not in ("localhost", "127.0.0.1"):
        return {"error": "Use the private Atlas tunnel."}, 403
    if request.method == "POST" and (not request.is_json or request.headers.get("X-Atlas") != "1"):
        return {"error": "Expected an Atlas JSON request."}, 400


@app.errorhandler(ValueError)
def invalid(error):
    return {"error": str(error)}, 400


@app.get("/")
def index():
    return send_from_directory(Path(__file__).parent / "public", "index.html")


@app.get("/assets/onboarding.md")
def onboarding_guide():
    public = Path(__file__).parent / "public"
    if (public / "onboarding.md").is_file():
        return send_from_directory(public, "onboarding.md", mimetype="text/plain")
    return send_from_directory(
        Path(__file__).resolve().parents[2] / "docs",
        "cross-account-onboarding.md",
        mimetype="text/plain",
    )


@app.get("/api/templates")
def templates():
    jobs = [template(mode, target(mode)) for mode in ROUTES.values()]
    for _, record in rows("TARGET"):
        jobs.append(
            template(
                ROUTES[record["jobType"]],
                record["aws"],
                record["targetRef"],
                record["targetVersion"],
                record["tenantId"],
                record["applicationId"],
                record["nodeId"],
            )
        )
    return jsonify(jobs)


@app.get("/api/jobs")
def jobs():
    return jsonify([{"id": ident, "job": job} for ident, job in rows("JOB")])


@app.post("/api/jobs")
def register():
    data = request.get_json()
    items = data if isinstance(data, list) else [data]
    if not 1 <= len(items) <= 50:
        raise ValueError("Upload 1 to 50 jobs at a time.")
    proposed = {}
    for job in items:
        job = normalize_job(job, get)
        validate_job(job, get)
        ident = job_id(job)
        existing = proposed.get(ident) or get("JOB", ident)
        if existing and existing != job:
            raise ValueError(
                "This version is registered. Increment jobDefinitionVersion to save a change."
            )
        proposed[ident] = job
    for ident, job in proposed.items():
        if not put("JOB", ident, job) and get("JOB", ident) != job:
            raise ValueError("Another registration won this version. Reload before retrying.")
    return {"ids": list(proposed)}


@app.post("/api/preview/<ident>")
def preview(ident):
    job = get("JOB", ident)
    if not job:
        return {"error": "Job does not exist."}, 404
    cmd = make_command(job, get)
    put("DRAFT#" + cmd["jobRunId"], "COMMAND", cmd)
    return {"topic": COMMAND, "key": key(cmd), "command": cmd}


@app.post("/api/produce/<run>")
def produce(run):
    cmd = get("DRAFT#" + run, "COMMAND")
    if not cmd:
        return {"error": "Preview does not exist."}, 404
    if expired(cmd):
        return {"error": "Preview expired. Create a new preview."}, 409
    if not put("RUN#" + run, "COMMAND", cmd):
        return {"error": "Already submitted. Follow the original run.", "run": run}, 409
    put("HISTORY", now() + "#" + run, {"id": run, "node": cmd["nodeId"], "time": now()})
    trace(cmd, "Console", "Producing command", topic=COMMAND, command=cmd)
    try:
        receipt = send("EXTERNAL", COMMAND, cmd, cmd)
    except Exception:
        logging.exception("Unconfirmed Kafka publication")
        trace(cmd, "Console", "Kafka acknowledgment unavailable. Check this run before retrying.")
        return {"error": "Publication uncertain. Follow the original run.", "run": run}, 503
    trace(
        cmd,
        "Console",
        "Broker acknowledged command",
        partition=receipt.partition,
        offset=receipt.offset,
    )
    return {"run": run, "partition": receipt.partition, "offset": receipt.offset}


@app.get("/api/history")
def history():
    return jsonify([entry for _, entry in rows("HISTORY")][-30:][::-1])


@app.get("/api/runs/<run>")
def details(run):
    cmd = get("RUN#" + run, "COMMAND")
    if not cmd:
        return {"error": "Run does not exist."}, 404
    events = sorted(
        [body for _, body in rows("RUN#" + run, "TRACE#")], key=lambda item: item["time"]
    )
    return {"command": cmd, "events": events}


def observe(event, message_key):
    if not isinstance(event, dict) or event.get("eventType") != "EXECUTION_OBSERVED":
        return
    run = event.get("jobRunId")
    if not isinstance(run, str):
        return
    cmd = get("RUN#" + run, "COMMAND")
    if (
        not cmd
        or key(cmd) != message_key
        or event.get("causationId") != cmd["eventId"]
        or event.get("workerId") != cmd["route"]["workerId"]
        or any(
            cmd[k] != event.get(k)
            for k in (
                "tenantId",
                "applicationId",
                "nodeId",
                "workflowRunId",
                "attemptId",
                "correlationId",
                "targetRef",
                "targetVersion",
            )
        )
    ):
        return
    put(
        "RUN#" + run,
        "TRACE#OBS#" + event["eventId"],
        {
            "time": now(),
            "service": "Kafka",
            "topic": OBSERVED,
            "message": event["executionStatus"],
            "observation": event,
        },
    )


def listen():
    try:
        consume("EXTERNAL", OBSERVED, "console", observe)
    except Exception:
        logging.exception("Observation consumer stopped")
        os._exit(1)


def gateway(token):
    def handle(environ, start_response):
        supplied = environ.pop("HTTP_X_ATLAS_ORIGIN", "")
        if (
            not token
            or not hmac.compare_digest(supplied.encode(), token.encode())
            or not environ["PATH_INFO"].startswith("/api/")
        ):
            return Response("Forbidden", status=403)(environ, start_response)
        environ["HTTP_HOST"] = "localhost"
        return app(environ, start_response)

    return handle


if __name__ == "__main__":
    threading.Thread(target=listen, daemon=True).start()
    threading.Thread(
        target=serve, args=(app,), kwargs={"host": "127.0.0.1", "port": 8080}, daemon=True
    ).start()
    secret = boto3.client("ssm").get_parameter(
        Name="/atlas/pilot/edge/bridge", WithDecryption=True
    )["Parameter"]["Value"]
    serve(gateway(secret), host="0.0.0.0", port=8081, threads=6)
