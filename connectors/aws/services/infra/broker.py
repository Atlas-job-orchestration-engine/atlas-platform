"""Provision the private single-broker demo instance. The SSM managed node is the SSH hop."""

import argparse
from pathlib import Path

from pilot import GROUP, NAME, session, tag_list

VPC = "vpc-0fda4f7ffdb5253cd"
SUBNET = "subnet-0fb21f7781fd127a2"
MANAGEMENT_GROUP = "sg-0b99c985d1e0a6cb0"
NAME = NAME + "-kraft"
ec2 = session.client("ec2")
ssm = session.client("ssm")


def instance():
    results = ec2.describe_instances(
        Filters=[
            {"Name": "tag:Name", "Values": [NAME]},
            {"Name": "vpc-id", "Values": [VPC]},
            {"Name": "instance-state-name", "Values": ["pending", "running", "stopping", "stopped"]},
        ]
    )["Reservations"]
    instances = [item for reservation in results for item in reservation["Instances"]]
    if len(instances) > 1:
        raise RuntimeError("Multiple Atlas broker instances")
    return instances[0] if instances else None


def provision(public_key):
    current = instance()
    if current:
        print(current["InstanceId"], current["PrivateIpAddress"])
        return
    groups = ec2.describe_security_groups(
        Filters=[
            {"Name": "vpc-id", "Values": [VPC]},
            {"Name": "group-name", "Values": [NAME]},
        ]
    )["SecurityGroups"]
    if groups:
        group = groups[0]["GroupId"]
    else:
        group = ec2.create_security_group(
            GroupName=NAME,
            Description="Private Atlas Kafka broker",
            VpcId=VPC,
            TagSpecifications=[{"ResourceType": "security-group", "Tags": tag_list}],
        )["GroupId"]
    for port, source in [(9098, GROUP), (22, MANAGEMENT_GROUP)]:
        try:
            ec2.authorize_security_group_ingress(
                GroupId=group,
                IpPermissions=[
                    {
                        "IpProtocol": "tcp",
                        "FromPort": port,
                        "ToPort": port,
                        "UserIdGroupPairs": [{"GroupId": source}],
                    }
                ],
            )
        except ec2.exceptions.ClientError as exc:
            if exc.response["Error"]["Code"] != "InvalidPermission.Duplicate":
                raise
    ami = ssm.get_parameter(
        Name="/aws/service/ami-amazon-linux-latest/al2023-ami-minimal-kernel-default-arm64"
    )["Parameter"]["Value"]
    root = ec2.describe_images(ImageIds=[ami])["Images"][0]["RootDeviceName"]
    key = Path(public_key).read_text().strip()
    assert key.startswith("ssh-ed25519 ") and "\n" not in key
    tags = list(tag_list) + [{"Key": "Name", "Value": NAME}]
    result = ec2.run_instances(
        ImageId=ami,
        InstanceType="t4g.micro",
        MinCount=1,
        MaxCount=1,
        CreditSpecification={"CpuCredits": "standard"},
        MetadataOptions={"HttpTokens": "required", "InstanceMetadataTags": "disabled"},
        NetworkInterfaces=[
            {"DeviceIndex": 0, "SubnetId": SUBNET, "Groups": [group], "AssociatePublicIpAddress": False}
        ],
        BlockDeviceMappings=[
            {
                "DeviceName": root,
                "Ebs": {
                    "VolumeType": "gp3",
                    "VolumeSize": 8,
                    "Encrypted": True,
                    "DeleteOnTermination": False,
                },
            }
        ],
        TagSpecifications=[{"ResourceType": kind, "Tags": tags} for kind in ("instance", "volume")],
        UserData="#cloud-config\nssh_authorized_keys:\n  - " + key + "\nssh_pwauth: false\n",
    )["Instances"][0]
    print(result["InstanceId"], result["PrivateIpAddress"], flush=True)
    ec2.get_waiter("instance_running").wait(InstanceIds=[result["InstanceId"]])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ssh_public_key")
    provision(parser.parse_args().ssh_public_key)
