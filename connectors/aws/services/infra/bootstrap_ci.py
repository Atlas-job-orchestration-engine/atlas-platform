"""One-time operator setup. No AWS access keys are stored in GitHub."""

import secrets

from pilot import (
    ACCOUNT,
    CLUSTER,
    NAME,
    REGION,
    SERVICES,
    allow,
    iam,
    policy,
    session,
    tag_list,
)

# GitHub's immutable repository and organization IDs from the OIDC settings API.
SUB = "repo:Atlas-job-orchestration-engine@369276577/atlas-connector-aws@1497352915:ref:refs/heads/main"
PROVIDER = "token.actions.githubusercontent.com"
ROLE = NAME + "-github"
SSM_PREFIX = "/atlas/pilot/edge/"
ssm = session.client("ssm")
params = f"arn:aws:ssm:{REGION}:{ACCOUNT}:parameter{SSM_PREFIX}"
ecs = f"arn:aws:ecs:{REGION}:{ACCOUNT}:"
iam_prefix = f"arn:aws:iam::{ACCOUNT}:role/{NAME}-"


def setup():
    trust = policy(
        [
            {
                "Effect": "Allow",
                "Principal": {"Federated": f"arn:aws:iam::{ACCOUNT}:oidc-provider/{PROVIDER}"},
                "Action": "sts:AssumeRoleWithWebIdentity",
                "Condition": {
                    "StringEquals": {
                        PROVIDER + ":aud": "sts.amazonaws.com",
                        PROVIDER + ":sub": SUB,
                    }
                },
            }
        ]
    )
    try:
        iam.create_role(RoleName=ROLE, AssumeRolePolicyDocument=trust, Tags=tag_list)
    except iam.exceptions.EntityAlreadyExistsException:
        current = iam.get_role(RoleName=ROLE)["Role"]
        if not all(t in current["Tags"] for t in tag_list):
            raise RuntimeError("Unexpected role owner")
        iam.update_assume_role_policy(RoleName=ROLE, PolicyDocument=trust)
    pass_role = allow("iam:PassRole", [iam_prefix + s for s in (*SERVICES, "execution")])
    pass_role["Condition"] = {"StringEquals": {"iam:PassedToService": "ecs-tasks.amazonaws.com"}}
    rules = [
        allow("ecr:GetAuthorizationToken", "*"),
        allow(
            [
                "ecr:" + op
                for op in (
                    "DescribeImages",
                    "BatchCheckLayerAvailability",
                    "InitiateLayerUpload",
                    "UploadLayerPart",
                    "CompleteLayerUpload",
                    "PutImage",
                    "BatchGetImage",
                )
            ],
            [f"arn:aws:ecr:{REGION}:{ACCOUNT}:repository/{NAME}/{s}" for s in SERVICES],
        ),
        allow(["ecs:RegisterTaskDefinition", "ecs:DescribeTaskDefinition"], "*"),
        allow(
            ["ecs:UpdateService", "ecs:DescribeServices"],
            [ecs + f"service/{CLUSTER}/{NAME}-{s}" for s in SERVICES],
        ),
        pass_role,
        allow("ssm:GetParameter", params + "distribution"),
        allow(["s3:GetObject", "s3:PutObject"], f"arn:aws:s3:::{NAME}-web-{ACCOUNT}/*"),
        allow("s3:ListBucket", f"arn:aws:s3:::{NAME}-web-{ACCOUNT}"),
    ]
    try:
        distribution = ssm.get_parameter(Name=SSM_PREFIX + "distribution")["Parameter"]["Value"]
        rules.append(
            allow(
                ["cloudfront:CreateInvalidation", "cloudfront:GetInvalidation"],
                f"arn:aws:cloudfront::{ACCOUNT}:distribution/{distribution}",
            )
        )
    except ssm.exceptions.ParameterNotFound:
        pass
    iam.put_role_policy(RoleName=ROLE, PolicyName="Delivery", PolicyDocument=policy(rules))
    for name in ("bridge", "password"):
        try:
            ssm.put_parameter(
                Name=SSM_PREFIX + name,
                Type="SecureString",
                Value=secrets.token_urlsafe(36),
                Tags=tag_list,
            )
        except ssm.exceptions.ParameterAlreadyExists:
            pass
    iam.put_role_policy(
        RoleName=NAME + "-console",
        PolicyName="EdgeRead",
        PolicyDocument=policy([allow("ssm:GetParameter", params + "bridge")]),
    )
    print("Configured", ROLE, "for", SUB)


if __name__ == "__main__":
    setup()
