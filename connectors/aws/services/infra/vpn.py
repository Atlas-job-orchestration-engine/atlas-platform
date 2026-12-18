"""Reconcile the Mumbai Kafka WireGuard gateway and encrypted team VPN profiles."""

import argparse
import base64
import configparser
import ipaddress
import secrets
import subprocess
import time
from pathlib import Path

from botocore.exceptions import ClientError
from broker import VPC, instance
from kafka_endpoint import registered_connection
from kraft.team_config import PEER_ADDRESSES, TEAM_PARAMETERS
from pilot import INSTANCE, session, tag_list

GATEWAY_GROUP = "atlas-kafka-wireguard"
ALLOCATION_ID = "eipalloc-0f004e0e8242e5aba"
GATEWAY_PORT = 51820
SCRIPTS = Path(__file__).with_name("wireguard")
DER_PREFIX = bytes.fromhex("302e020100300506032b656e04220420")
PUBLIC_DER_PREFIX = bytes.fromhex("302a300506032b656e032100")


def wg_public(private, openssl):
    raw = base64.b64decode(private, validate=True)
    if len(raw) != 32:
        raise ValueError("Invalid WireGuard private key length")
    public = subprocess.run(
        [openssl, "pkey", "-inform", "DER", "-pubout", "-outform", "DER"],
        input=DER_PREFIX + raw,
        capture_output=True,
        check=True,
    ).stdout
    if len(public) != len(PUBLIC_DER_PREFIX) + 32 or not public.startswith(
        PUBLIC_DER_PREFIX
    ):
        raise RuntimeError("OpenSSL returned an invalid X25519 public key")
    return base64.b64encode(public[-32:]).decode()


def validate_key(value):
    if len(base64.b64decode(value, validate=True)) != 32:
        raise ValueError("Invalid WireGuard key")
    return value


def client_profile(private, address, server_public, endpoint, broker):
    return (
        f"[Interface]\nPrivateKey = {private}\nAddress = {address}\nMTU = 1380\n\n"
        f"[Peer]\nPublicKey = {server_public}\nEndpoint = {endpoint}\n"
        f"AllowedIPs = {broker}/32\nPersistentKeepalive = 25\n"
    )


def run_ssm(ssm, script, comment):
    request = ssm.send_command(
        InstanceIds=[INSTANCE],
        DocumentName="AWS-RunShellScript",
        Comment=comment,
        Parameters={"commands": [script], "executionTimeout": ["300"]},
    )
    command = request["Command"]["CommandId"]
    for _ in range(100):
        try:
            result = ssm.get_command_invocation(CommandId=command, InstanceId=INSTANCE)
        except ssm.exceptions.InvocationDoesNotExist:
            time.sleep(3)
            continue
        if result["Status"] == "Success":
            return result["StandardOutputContent"]
        if result["Status"] in ("Cancelled", "Failed", "TimedOut"):
            # Command output can include operational data; inspect it privately via SSM.
            raise RuntimeError(f"SSM command {command} failed: {result['Status']}")
        time.sleep(3)
    raise TimeoutError(f"SSM command {command} has not completed")


def ensure_rule(method, group_id, permission):
    try:
        method(GroupId=group_id, IpPermissions=[permission])
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "InvalidPermission.Duplicate":
            raise


def group_rule(port, source_group):
    return {
        "IpProtocol": "tcp",
        "FromPort": port,
        "ToPort": port,
        "UserIdGroupPairs": [{"GroupId": source_group}],
    }


def udp_rule():
    return {
        "IpProtocol": "udp",
        "FromPort": GATEWAY_PORT,
        "ToPort": GATEWAY_PORT,
        "IpRanges": [{"CidrIp": "0.0.0.0/0"}],
    }


def rule_identity(permission):
    return (
        permission["IpProtocol"],
        permission.get("FromPort"),
        permission.get("ToPort"),
        tuple(
            sorted(item["GroupId"] for item in permission.get("UserIdGroupPairs", []))
        ),
        tuple(sorted(item["CidrIp"] for item in permission.get("IpRanges", []))),
        tuple(sorted(item["CidrIpv6"] for item in permission.get("Ipv6Ranges", []))),
        tuple(
            sorted(item["PrefixListId"] for item in permission.get("PrefixListIds", []))
        ),
    )


def validate_group(group, inbound, outbound, exact=False):
    for name, desired in (
        ("IpPermissions", inbound),
        ("IpPermissionsEgress", outbound),
    ):
        actual = {rule_identity(rule) for rule in group[name]}
        expect = {rule_identity(rule) for rule in desired}
        if not actual <= expect or (exact and actual != expect):
            raise RuntimeError(
                f"Unexpected access rules on managed group {group['GroupId']}"
            )


def gateway_network(ec2, gateway, broker, apply):
    eno = gateway["NetworkInterfaces"]
    if len(eno) != 1 or len(broker["SecurityGroups"]) != 1:
        raise RuntimeError("Expected the pilot's dedicated network and broker group")
    broker_group = broker["SecurityGroups"][0]["GroupId"]
    groups = ec2.describe_security_groups(
        Filters=[
            {"Name": "vpc-id", "Values": [VPC]},
            {"Name": "group-name", "Values": [GATEWAY_GROUP]},
        ]
    )["SecurityGroups"]
    if len(groups) > 1:
        raise RuntimeError("Ambiguous WireGuard gateway security group")
    if not groups:
        if not apply:
            raise RuntimeError("WireGuard gateway security group is missing")
        group_id = ec2.create_security_group(
            VpcId=VPC,
            GroupName=GATEWAY_GROUP,
            Description="Authenticated WireGuard access to Atlas Kafka only",
            TagSpecifications=[
                {
                    "ResourceType": "security-group",
                    "Tags": [*tag_list, {"Key": "Name", "Value": GATEWAY_GROUP}],
                }
            ],
        )["GroupId"]
        group = ec2.describe_security_groups(GroupIds=[group_id])["SecurityGroups"][0]
        if group["IpPermissionsEgress"]:
            ec2.revoke_security_group_egress(
                GroupId=group_id, IpPermissions=group["IpPermissionsEgress"]
            )
        group = ec2.describe_security_groups(GroupIds=[group_id])["SecurityGroups"][0]
    else:
        group = groups[0]
        group_id = group["GroupId"]
    inbound = [udp_rule()]
    outbound = [group_rule(9098, broker_group)]
    validate_group(group, inbound, outbound, exact=not apply)
    if apply:
        ensure_rule(ec2.authorize_security_group_egress, group_id, outbound[0])
        ensure_rule(
            ec2.authorize_security_group_ingress,
            broker_group,
            group_rule(9098, group_id),
        )
        ensure_rule(ec2.authorize_security_group_ingress, group_id, inbound[0])
        attached = [g["GroupId"] for g in gateway["SecurityGroups"]]
        if group_id not in attached:
            ec2.modify_instance_attribute(
                InstanceId=INSTANCE, Groups=attached + [group_id]
            )
    else:
        if group_id not in [g["GroupId"] for g in gateway["SecurityGroups"]]:
            raise RuntimeError(
                "WireGuard security group is not attached to the gateway"
            )
        broker_permissions = ec2.describe_security_groups(GroupIds=[broker_group])[
            "SecurityGroups"
        ][0]["IpPermissions"]
        if not any(
            rule["IpProtocol"] == "tcp"
            and rule.get("FromPort") == rule.get("ToPort") == 9098
            and group_id
            in {item["GroupId"] for item in rule.get("UserIdGroupPairs", [])}
            for rule in broker_permissions
        ):
            raise RuntimeError("Broker does not allow the WireGuard gateway")
    print("WireGuard security group verified", group_id)


def stable_address(ec2, gateway, allocation, apply):
    address = ec2.describe_addresses(AllocationIds=[allocation])["Addresses"][0]
    eni = gateway["NetworkInterfaces"][0]["NetworkInterfaceId"]
    if address.get("AssociationId") and address.get("NetworkInterfaceId") != eni:
        raise RuntimeError("Elastic IP is attached to another resource")
    if not address.get("AssociationId"):
        if not apply:
            raise RuntimeError("Elastic IP is not attached")
        ec2.associate_address(
            InstanceId=INSTANCE, AllocationId=allocation, AllowReassociation=False
        )
    if apply:
        ec2.create_tags(
            Resources=[allocation],
            Tags=[*tag_list, {"Key": "Name", "Value": GATEWAY_GROUP}],
        )
    for _ in range(20):
        current = ec2.describe_addresses(AllocationIds=[allocation])["Addresses"][0]
        if (
            current.get("NetworkInterfaceId") == eni
            and current.get("PublicIp") == address["PublicIp"]
        ):
            return f"{current['PublicIp']}:{GATEWAY_PORT}"
        time.sleep(2)
    raise RuntimeError("Elastic IP association was not confirmed")


def profiles(ssm, server_public, endpoint, broker, openssl, apply):
    peers = {}
    for team, address in PEER_ADDRESSES.items():
        parameter = TEAM_PARAMETERS + team + "/wireguard"
        try:
            saved = ssm.get_parameter(Name=parameter, WithDecryption=True)["Parameter"][
                "Value"
            ]
        except ssm.exceptions.ParameterNotFound:
            if not apply:
                raise RuntimeError(f"Missing WireGuard profile for {team}") from None
            saved = None
        if saved:
            parsed = configparser.ConfigParser(interpolation=None)
            parsed.read_string(saved)
            private = validate_key(parsed["Interface"]["PrivateKey"])
            if parsed["Interface"]["Address"] != address:
                raise RuntimeError(f"Unexpected saved peer address for {team}")
        else:
            private = base64.b64encode(secrets.token_bytes(32)).decode()
        if saved:
            if not apply and (
                parsed["Peer"]["PublicKey"] != server_public
                or parsed["Peer"]["Endpoint"] != endpoint
                or parsed["Peer"]["AllowedIPs"] != broker + "/32"
            ):
                raise RuntimeError(f"Stale WireGuard profile for {team}")
        current = client_profile(private, address, server_public, endpoint, broker)
        if apply and current.strip() != str(saved or "").strip():
            ssm.put_parameter(
                Name=parameter,
                Type="SecureString",
                Value=current,
                Overwrite=bool(saved),
            )
        public = wg_public(private, openssl)
        if public in peers:
            raise RuntimeError("Duplicate WireGuard peer identity")
        peers[public] = address
    return peers


def reconcile(args):
    ec2 = session.client("ec2")
    ssm = session.client("ssm")
    gateway = ec2.describe_instances(InstanceIds=[INSTANCE])["Reservations"][0][
        "Instances"
    ][0]
    broker = instance()
    if not broker or any(
        item["VpcId"] != VPC or item["State"]["Name"] != "running"
        for item in (gateway, broker)
    ):
        raise RuntimeError(
            "Expected the running private Atlas broker and management gateway"
        )
    ip = str(ipaddress.IPv4Address(broker["PrivateIpAddress"]))
    if registered_connection()["endpoint"] != ip + ":9098":
        raise RuntimeError("Broker registration does not match the running instance")
    apply = args.apply
    if apply:
        public = validate_key(
            run_ssm(
                ssm, (SCRIPTS / "prepare.sh").read_text(), "Atlas WireGuard prepare"
            ).strip()
        )
    else:
        result = run_ssm(
            ssm, (SCRIPTS / "check.sh").read_text(), "Atlas WireGuard check"
        ).splitlines()
        public = validate_key(result[0].strip())
    endpoint = stable_address(ec2, gateway, args.allocation_id, apply)
    expected = profiles(ssm, public, endpoint, ip, args.openssl, apply)
    if apply:
        blocks = "\n\n".join(
            f"[Peer]\n# {team}\nPublicKey = {key}\nAllowedIPs = {address}"
            for (team, _), (key, address) in zip(
                PEER_ADDRESSES.items(), expected.items(), strict=True
            )
        )
        script = (
            (SCRIPTS / "configure.sh")
            .read_text()
            .replace("@BROKER_IP@", ip)
            .replace("@PEERS@", blocks)
        )
        run_ssm(ssm, script, "Atlas WireGuard reconcile")
        result = run_ssm(
            ssm, (SCRIPTS / "check.sh").read_text(), "Atlas WireGuard check"
        ).splitlines()
    actual = dict(line.split() for line in result[1:] if line.strip())
    if result[0].strip() != public or actual != expected:
        raise RuntimeError(
            "Live WireGuard peer configuration differs from encrypted team profiles"
        )
    # Only open internet ingress once the gateway admits the intended traffic.
    gateway_network(ec2, gateway, broker, apply)
    if apply:
        gateway = ec2.describe_instances(InstanceIds=[INSTANCE])["Reservations"][0][
            "Instances"
        ][0]
        gateway_network(ec2, gateway, broker, False)
    print(
        f"Verified {len(actual)} peers, persistent service, firewall and Elastic IP {endpoint}"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Reconcile resources; default checks existing state",
    )
    parser.add_argument(
        "--allocation-id",
        default=ALLOCATION_ID,
        help="Reserved Atlas gateway Elastic IP allocation",
    )
    parser.add_argument(
        "--openssl",
        default="openssl",
        help="OpenSSL 3 executable for X25519 public key derivation",
    )
    reconcile(parser.parse_args())
