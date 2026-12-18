"""Publish static assets only after the ECS release has stabilized."""

import hashlib
import os
from pathlib import Path

from pilot import ACCOUNT, NAME, session

BUCKET = NAME + "-web-" + ACCOUNT
ROOT = Path(__file__).resolve().parents[1] / "console" / "public"


def main():
    s3 = session.client("s3")
    cdn = session.client("cloudfront")
    ssm = session.client("ssm")
    changed = False
    for file, content_type, source in [
        ("style.css", "text/css", ROOT / "style.css"),
        ("app.js", "text/javascript", ROOT / "app.js"),
        ("guide.js", "text/javascript", ROOT / "guide.js"),
        ("connectors.js", "text/javascript", ROOT / "connectors.js"),
        ("index.html", "text/html", ROOT / "index.html"),
        (
            "onboarding.md", "text/plain",
            ROOT.parents[2] / "docs/cross-account-onboarding.md",
        ),
    ]:
        key = file if file == "index.html" else "assets/" + file
        data = source.read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        try:
            existing = s3.get_object(Bucket=BUCKET, Key=key)
            if hashlib.sha256(existing["Body"].read()).hexdigest() == digest:
                continue
        except s3.exceptions.NoSuchKey:
            pass
        s3.put_object(
            Bucket=BUCKET,
            Key=key,
            Body=data,
            ContentType=content_type + "; charset=utf-8",
            CacheControl="max-age=0, s-maxage=3600, must-revalidate",
        )
        changed = True
        print("Published", key)
    try:
        distribution = ssm.get_parameter(Name="/atlas/pilot/edge/distribution")["Parameter"]["Value"]
    except ssm.exceptions.ParameterNotFound:
        print(
            "::warning::No CloudFront distribution. Private S3 assets synced. Check account verification."
        )
        return
    if (
        changed
        or os.getenv("GITHUB_EVENT_NAME") == "workflow_dispatch"
        or int(os.getenv("GITHUB_RUN_ATTEMPT", 1)) > 1
    ):
        invalidation = cdn.create_invalidation(
            DistributionId=distribution,
            InvalidationBatch={
                "CallerReference": os.environ["GITHUB_RUN_ID"] + "-" + os.environ["GITHUB_RUN_ATTEMPT"],
                "Paths": {"Quantity": 1, "Items": ["/*"]},
            },
        )["Invalidation"]
        cdn.get_waiter("invalidation_completed").wait(
            DistributionId=distribution, Id=invalidation["Id"]
        )
        print("CloudFront invalidation completed", distribution)
    else:
        print("Web assets unchanged")


if __name__ == "__main__":
    main()
