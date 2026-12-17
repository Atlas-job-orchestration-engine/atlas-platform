"""Operator bootstrap for private S3, CloudFront and API Gateway to ECS via Cloud Map."""

import base64
import hashlib
import json
import time

from pilot import (
    ACCOUNT,
    CLUSTER,
    GROUP,
    NAME,
    REGION,
    SUBNETS,
    ecs,
    session,
    tag_list,
    tags,
)

VPC = "vpc-0fda4f7ffdb5253cd"
WEB = NAME + "-web"
BUCKET = WEB + "-" + ACCOUNT
NS = "pilot.atlas.internal"
PREFIX = "/atlas/pilot/edge/"
ssm, ec2, cloudmap, gw, s3, cdn = [
    session.client(s) for s in ("ssm", "ec2", "servicediscovery", "apigatewayv2", "s3", "cloudfront")
]


def parameter(name):
    return ssm.get_parameter(Name=PREFIX + name, WithDecryption=True)["Parameter"]["Value"]


def security_group(name):
    found = ec2.describe_security_groups(
        Filters=[{"Name": "vpc-id", "Values": [VPC]}, {"Name": "group-name", "Values": [name]}]
    )["SecurityGroups"]
    if found:
        if not all(tag in found[0].get("Tags", []) for tag in tag_list):
            raise RuntimeError("Unexpected group ownership")
        return found[0]["GroupId"]
    return ec2.create_security_group(
        GroupName=name,
        Description=name,
        VpcId=VPC,
        TagSpecifications=[{"ResourceType": "security-group", "Tags": tag_list}],
    )["GroupId"]


def network():
    link_sg = security_group(WEB + "-link")
    api_sg = security_group(WEB + "-api")
    try:
        ec2.authorize_security_group_ingress(
            GroupId=api_sg,
            IpPermissions=[
                {
                    "IpProtocol": "tcp",
                    "FromPort": 8081,
                    "ToPort": 8081,
                    "UserIdGroupPairs": [{"GroupId": link_sg}],
                }
            ],
        )
    except ec2.exceptions.ClientError as exc:
        if exc.response["Error"]["Code"] != "InvalidPermission.Duplicate":
            raise
    link = next((i for i in gw.get_vpc_links()["Items"] if i["Name"] == WEB), None)
    if not link:
        link = gw.create_vpc_link(Name=WEB, SubnetIds=SUBNETS, SecurityGroupIds=[link_sg], Tags=tags)
    print("VPC link", link["VpcLinkId"], flush=True)
    namespace = next((i for i in cloudmap.list_namespaces()["Namespaces"] if i["Name"] == NS), None)
    if not namespace:
        op = cloudmap.create_private_dns_namespace(Name=NS, Vpc=VPC, Tags=tag_list)["OperationId"]
        while True:
            status = cloudmap.get_operation(OperationId=op)["Operation"]
            if status["Status"] == "SUCCESS":
                break
            if status["Status"] == "FAIL":
                raise RuntimeError(status["ErrorMessage"])
            time.sleep(3)
        namespace = {"Id": status["Targets"]["NAMESPACE"]}
    services = cloudmap.list_services(Filters=[{"Name": "NAMESPACE_ID", "Values": [namespace["Id"]]}])
    srv = next((i for i in services["Services"] if i["Name"] == "console"), None)
    if not srv:
        srv = cloudmap.create_service(
            Name="console",
            NamespaceId=namespace["Id"],
            DnsConfig={"DnsRecords": [{"Type": "SRV", "TTL": 10}], "RoutingPolicy": "MULTIVALUE"},
            HealthCheckCustomConfig={"FailureThreshold": 1},
            Tags=tag_list,
        )["Service"]
    print("Cloud Map", srv["Arn"], flush=True)
    family = NAME + "-console"
    service = ecs.describe_services(cluster=CLUSTER, services=[family])["services"][0]
    if not service["serviceRegistries"]:
        ecs.update_service(
            cluster=CLUSTER,
            service=family,
            serviceRegistries=[{"registryArn": srv["Arn"], "port": 8081}],
            networkConfiguration={
                "awsvpcConfiguration": {
                    "subnets": SUBNETS,
                    "securityGroups": [GROUP, api_sg],
                    "assignPublicIp": "ENABLED",
                }
            },
        )
    elif service["serviceRegistries"][0]["registryArn"] != srv["Arn"]:
        raise RuntimeError("Unexpected service registry")
    api = next((i for i in gw.get_apis()["Items"] if i["Name"] == WEB), None)
    if not api:
        api = gw.create_api(Name=WEB, ProtocolType="HTTP", Tags=tags)
    api_id = api["ApiId"]
    for _ in range(90):
        state = gw.get_vpc_link(VpcLinkId=link["VpcLinkId"])["VpcLinkStatus"]
        if state == "AVAILABLE":
            break
        if state == "FAILED":
            raise RuntimeError("VPC link failed")
        time.sleep(5)
    else:
        raise TimeoutError("Waiting for VPC link")
    integrations = gw.get_integrations(ApiId=api_id)["Items"]
    integration = next((i for i in integrations if i["IntegrationUri"] == srv["Arn"]), None)
    if not integration:
        integration = gw.create_integration(
            ApiId=api_id,
            IntegrationType="HTTP_PROXY",
            IntegrationMethod="ANY",
            IntegrationUri=srv["Arn"],
            ConnectionType="VPC_LINK",
            ConnectionId=link["VpcLinkId"],
            PayloadFormatVersion="1.0",
            RequestParameters={"overwrite:path": "$request.path"},
        )
    routes = gw.get_routes(ApiId=api_id)["Items"]
    if not routes:
        gw.create_route(
            ApiId=api_id,
            RouteKey="ANY /api/{proxy+}",
            Target="integrations/" + integration["IntegrationId"],
        )
    if not gw.get_stages(ApiId=api_id)["Items"]:
        gw.create_stage(
            ApiId=api_id,
            StageName="$default",
            AutoDeploy=True,
            DefaultRouteSettings={"ThrottlingBurstLimit": 30, "ThrottlingRateLimit": 15},
        )
    print("API", api["ApiEndpoint"], flush=True)
    return api["ApiEndpoint"].split("//")[1]


def login():
    raw = "atlas:" + parameter("password")
    expected = "Basic " + base64.b64encode(raw.encode()).decode()
    digest = hashlib.sha256(expected.encode()).hexdigest()
    code = """
var crypto = require('crypto');
function handler(event) {
    var r = event.request;
    var auth = r.headers.authorization;
    if (!auth || crypto.createHash('sha256').update(auth.value).digest('hex') !== 'DIGEST') {
        return {statusCode:401, statusDescription:"Unauthorized", headers:{
            'www-authenticate':{value:'Basic realm="Atlas pilot"'},
            'cache-control':{value:'no-store'}
        }};
    }
    delete r.headers.authorization;
    if (r.method === "POST" && (!r.headers.origin ||
        r.headers.origin.value !== "https://" + r.headers.host.value)) {
        return {statusCode:403, statusDescription:"Forbidden"};
    }
    return r;
}
""".replace("DIGEST", digest)
    options = dict(
        Name=WEB,
        FunctionCode=code.encode(),
        FunctionConfig={"Comment": WEB, "Runtime": "cloudfront-js-2.0"},
    )
    try:
        fn = cdn.create_function(**options)
    except cdn.exceptions.FunctionAlreadyExists:
        fn = cdn.update_function(**options, IfMatch=cdn.describe_function(Name=WEB)["ETag"])
    published = cdn.publish_function(Name=WEB, IfMatch=fn["ETag"])
    return published["FunctionSummary"]["FunctionMetadata"]["FunctionARN"]


def distribution(api):
    try:
        s3.head_bucket(Bucket=BUCKET, ExpectedBucketOwner=ACCOUNT)
    except s3.exceptions.ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        s3.create_bucket(Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": REGION})
    s3.put_public_access_block(
        Bucket=BUCKET,
        PublicAccessBlockConfiguration={
            "BlockPublicAcls": True,
            "IgnorePublicAcls": True,
            "BlockPublicPolicy": True,
            "RestrictPublicBuckets": True,
        },
    )
    s3.put_bucket_tagging(Bucket=BUCKET, Tagging={"TagSet": tag_list})
    fn = login()
    controls = cdn.list_origin_access_controls()["OriginAccessControlList"].get("Items", [])
    oac = next((c for c in controls if c["Name"] == WEB), None)
    if not oac:
        oac = cdn.create_origin_access_control(
            OriginAccessControlConfig={
                "Name": WEB,
                "OriginAccessControlOriginType": "s3",
                "SigningBehavior": "always",
                "SigningProtocol": "sigv4",
            }
        )["OriginAccessControl"]
    origins = [
        {
            "Id": "assets",
            "DomainName": f"{BUCKET}.s3.{REGION}.amazonaws.com",
            "OriginAccessControlId": oac["Id"],
            "S3OriginConfig": {"OriginAccessIdentity": ""},
        },
        {
            "Id": "api",
            "DomainName": api,
            "CustomOriginConfig": {
                "HTTPPort": 80,
                "HTTPSPort": 443,
                "OriginProtocolPolicy": "https-only",
                "OriginSslProtocols": {"Quantity": 1, "Items": ["TLSv1.2"]},
            },
            "CustomHeaders": {
                "Quantity": 1,
                "Items": [{"HeaderName": "X-Atlas-Origin", "HeaderValue": parameter("bridge")}],
            },
        },
    ]
    cache = {
        "TargetOriginId": "assets",
        "ViewerProtocolPolicy": "https-only",
        "Compress": True,
        "ResponseHeadersPolicyId": "67f7725c-6f97-4210-82d7-5512b31e9d03",
        "FunctionAssociations": {
            "Quantity": 1,
            "Items": [{"EventType": "viewer-request", "FunctionARN": fn}],
        },
    }
    policies = cdn.list_cache_policies(Type="managed")["CachePolicyList"]["Items"]
    ids = {p["CachePolicy"]["CachePolicyConfig"]["Name"]: p["CachePolicy"]["Id"] for p in policies}
    cache["CachePolicyId"] = ids["Managed-CachingOptimized"]
    api_cache = dict(
        cache,
        PathPattern="/api/*",
        TargetOriginId="api",
        CachePolicyId=ids["Managed-CachingDisabled"],
        OriginRequestPolicyId="b689b0a8-53d0-40ab-baf2-68738e2966ac",
        AllowedMethods={
            "Quantity": 7,
            "Items": ["HEAD", "GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        },
    )
    config = {
        "CallerReference": WEB,
        "Comment": WEB,
        "Enabled": True,
        "DefaultRootObject": "index.html",
        "Origins": {"Quantity": 2, "Items": origins},
        "DefaultCacheBehavior": cache,
        "CacheBehaviors": {"Quantity": 1, "Items": [api_cache]},
        "CustomErrorResponses": {
            "Quantity": 2,
            "Items": [{"ErrorCode": n, "ErrorCachingMinTTL": 0} for n in (403, 404)],
        },
    }
    existing = cdn.list_distributions()["DistributionList"].get("Items", [])
    dist = next((d for d in existing if d["Comment"] == WEB), None)
    if not dist:
        dist = cdn.create_distribution(DistributionConfig=config)["Distribution"]
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": {"Service": "cloudfront.amazonaws.com"},
                "Action": "s3:GetObject",
                "Resource": "arn:aws:s3:::" + BUCKET + "/*",
                "Condition": {"StringEquals": {"AWS:SourceArn": dist["ARN"]}},
            }
        ],
    }
    s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
    ssm.put_parameter(Name=PREFIX + "distribution", Value=dist["Id"], Type="String", Overwrite=True)
    print("CloudFront", dist["Id"], "https://" + dist["DomainName"], flush=True)


if __name__ == "__main__":
    import bootstrap_ci

    bootstrap_ci.setup()
    distribution(network())
    bootstrap_ci.setup()
