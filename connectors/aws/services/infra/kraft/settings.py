"""Generate broker settings and isolated daemon credentials without printing secret values."""

import argparse
import ipaddress
import os
import secrets
import subprocess
from pathlib import Path

from pilot import SERVICES


def prepare(ip, folder):
    os.umask(0o077)
    address = str(ipaddress.IPv4Address(ip))
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    folder.chmod(0o700)
    scram = folder / "scram"
    if scram.exists():
        raise ValueError("Reuse the existing bundle or choose a new directory")
    passwords = {name: secrets.token_urlsafe(32) for name in ("broker-admin", *SERVICES)}
    scram.write_text("".join(f"{name}={value}\n" for name, value in passwords.items()))
    store_password = secrets.token_urlsafe(24)
    (folder / "ca.conf").write_text(
        "[req]\ndistinguished_name=dn\nx509_extensions=root\n[dn]\n"
        "[root]\nbasicConstraints=critical,CA:TRUE,pathlen:0\n"
        "keyUsage=critical,keyCertSign,cRLSign\nsubjectKeyIdentifier=hash\n"
    )
    subprocess.run(
        [
            "openssl",
            "req",
            "-new",
            "-newkey",
            "rsa:3072",
            "-nodes",
            "-x509",
            "-days",
            "1095",
            "-config",
            "ca.conf",
            "-subj",
            "/CN=Atlas Pilot Kafka CA",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
        ],
        cwd=folder,
        check=True,
    )
    subprocess.run(
        [
            "openssl",
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=" + address,
            "-keyout",
            "server.key",
            "-out",
            "server.csr",
        ],
        cwd=folder,
        check=True,
    )
    (folder / "extensions").write_text(
        f"subjectAltName=IP:{address}\nextendedKeyUsage=serverAuth\n"
        "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
        "authorityKeyIdentifier=keyid,issuer\nsubjectKeyIdentifier=hash\n"
    )
    subprocess.run(
        [
            "openssl",
            "x509",
            "-req",
            "-days",
            "730",
            "-in",
            "server.csr",
            "-CA",
            "ca.pem",
            "-CAkey",
            "ca.key",
            "-CAcreateserial",
            "-extfile",
            "extensions",
            "-out",
            "server.pem",
        ],
        cwd=folder,
        check=True,
    )
    subprocess.run(
        [
            "openssl",
            "pkcs12",
            "-export",
            "-in",
            "server.pem",
            "-inkey",
            "server.key",
            "-certfile",
            "ca.pem",
            "-out",
            "server.p12",
            "-passout",
            "stdin",
        ],
        input=store_password + "\n",
        text=True,
        cwd=folder,
        check=True,
    )
    jaas = (
        'org.apache.kafka.common.security.scram.ScramLoginModule required username="broker-admin" '
        f'password="{passwords["broker-admin"]}";'
    )
    (folder / "server.properties").write_text(f"""process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
listeners=SASL_SSL://0.0.0.0:9098,CONTROLLER://127.0.0.1:9093
advertised.listeners=SASL_SSL://{address}:9098
controller.listener.names=CONTROLLER
listener.security.protocol.map=SASL_SSL:SASL_SSL,CONTROLLER:PLAINTEXT
inter.broker.listener.name=SASL_SSL
sasl.mechanism.inter.broker.protocol=SCRAM-SHA-512
sasl.enabled.mechanisms=SCRAM-SHA-512
listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config={jaas}
ssl.keystore.type=PKCS12
ssl.keystore.location=/etc/atlas-kafka/server.p12
ssl.keystore.password={store_password}
ssl.key.password={store_password}
ssl.truststore.type=PEM
ssl.truststore.location=/etc/atlas-kafka/ca.pem
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
super.users=User:broker-admin;User:ANONYMOUS
allow.everyone.if.no.acl.found=false
auto.create.topics.enable=false
log.dirs=/var/lib/atlas-kafka/data
num.partitions=3
default.replication.factor=1
min.insync.replicas=1
offsets.topic.replication.factor=1
offsets.topic.num.partitions=3
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
transaction.state.log.num.partitions=3
log.retention.hours=72
log.retention.bytes=67108864
log.segment.bytes=16777216
log.retention.check.interval.ms=60000
num.network.threads=2
num.io.threads=4
group.initial.rebalance.delay.ms=500
""")
    (folder / "admin.properties").write_text(f"""security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config={jaas}
ssl.truststore.type=PEM
ssl.truststore.location=/etc/atlas-kafka/ca.pem
""")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("address")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    prepare(args.address, args.output)
