# Private Kafka for the Mumbai demo

| Resource | Current value |
| --- | --- |
| Broker | Apache Kafka 3.9.2, combined KRaft broker and controller |
| EC2 | `i-0f78234c4f7c6a6ac`, Linux ARM64 `t4g.micro`, Standard CPU credits |
| Storage | Encrypted 8 GiB gp3 root volume, retained if the instance is terminated |
| Network | `vpc-0fda4f7ffdb5253cd`, private subnet `subnet-0fb21f7781fd127a2` |
| Client endpoint | `172.31.65.223:9098` |
| Authentication | Verified TLS and SCRAM-SHA-512. Kafka ACLs scope topic operations and group access |
| Retention | 72 hours or 64 MiB per partition, checked every minute, with 16 MiB log segments |
| CPU and memory | Java heap 256–384 MiB. CPU credit balance and memory headroom limit sustained load |
| Archive | Encrypted S3 objects under `s3://atlas-pilot-kafka-archive-117889972903/msk-retirement/1797543368/` |

The eight AWS pilot topics use their original names, three partitions and one replica. The console, connector, observer and six adapters retain their existing ECS service definitions and use this same broker. Earlier retained MSK records and offsets are in the archive. Inspect them outside the live command topics. Replaying an old command may start AWS work. The [team quick start](../team-kafka.md) lists the separate connector team topics.

## Client configuration and release

The runtime's `EXTERNAL` and `INTERNAL` environment variables are both assigned the private endpoint when used by a service. `KAFKA_AUTH=SCRAM`, `KAFKA_USERNAME` and `KAFKA_CA_PEM` are task settings. ECS injects `KAFKA_PASSWORD` from the service-specific SecureString at `/atlas/pilot/kafka/password/<service>`. The connection and public CA are recorded at `/atlas/pilot/kafka/connection`. GitHub Actions preserves those settings as it rolls forward an image. The operator provisioning script reads that same connection record.

For a new service or team, create a client-specific Kafka principal and ACLs before sharing its configuration. Replacing a password in Parameter Store requires launching new ECS tasks that use it. For an interruption-free credential change, stage a new principal and ECS configuration first and remove the old principal once the deployment is stable. [Team Kafka connection guide](../shared-kafka-access.md)

## Broker operations

The instance has no public IP, NAT gateway, or AWS API service role. The management SSH connection uses SSM port forwarding through the existing Mumbai management host. Its security group permits access to this broker's SSH port. Verify the host key from the instance console before connecting.

For team laptops, the WireGuard gateway runs on the management instance `i-095c14a135a85fa94` using Elastic IP `13.235.118.34` (allocation `eipalloc-0f004e0e8242e5aba`). Keep this allocation associated with the gateway so clients retain a stable endpoint after instance restart. WireGuard is managed by `wg-quick@atlaswg.service`, with persistent forwarding and a firewall that routes only Kafka TCP 9098. Kafka is managed by `atlas-kafka.service` and stores its data on the encrypted EBS volume.

## Reconcile the VPN and team topics

Run these operator commands from the connector's `services/infra` directory with an authorized Atlas AWS profile and the dependencies in `services/requirements.txt`. Use OpenSSL 3 for X25519 key derivation. The default mode reads and verifies the configuration.

```sh
export AWS_PROFILE=atlas-demo
python3 vpn.py --openssl /path/to/openssl3
python3 vpn.py --apply --openssl /path/to/openssl3
```

On Linux, use `--openssl openssl` with OpenSSL 3 installed. On Apple Silicon Homebrew installations, use `/opt/homebrew/opt/openssl@3/bin/openssl`. Omit `--apply` for a verification run.

The [VPN reconciler](../../services/infra/vpn.py) checks the gateway and private broker, attaches the reserved Elastic IP when needed, configures the dedicated security group, and runs the [WireGuard configuration](../../services/infra/wireguard/configure.sh) through SSM. It retains the gateway's on-disk server key and updates existing SecureString profiles without rotating their client keys. The systemd unit retries failed starts and persists the firewall and IP forwarding. If the gateway's EBS volume is replaced, preserve its server key during recovery or regenerate profiles against the newly created identity.

The eight AWS topics and their ACLs are defined in [topics.py](../../services/infra/kraft/topics.py). The four shared connector topic pairs, group prefixes and WireGuard peer addresses are defined in [team_config.py](../../services/infra/kraft/team_config.py).

Set up the private SSM/SSH management hop to the broker and verify its SSH host key. An example local port-forward command after creating the operator's SSH configuration is:

```sh
ssh -F /path/to/ssh_config -N -L 127.0.0.1:19098:127.0.0.1:9098 atlas-kraft
```

From another terminal in `services/infra`, check the live topics and ACLs, or reconcile them using the private broker SSH configuration:

```sh
python3 -m kraft.teams --forward-port 19098
python3 -m kraft.teams --apply --forward-port 19098 --ssh-config /path/to/ssh_config
```

The operator script reads each team's SCRAM password from its own SecureString, creates only missing credentials and topic names, and applies the exact team permissions. Its local tunnel preserves TLS certificate verification against the private broker IP.

Export a team's VPN profile, Kafka config, TLS certificate and connection test into a private local folder outside the repository:

```sh
python3 -m kraft.export_team --team snowflake --output /tmp/atlas-private-bundles
```

Omit `--team` to export all four teams. Each ZIP contains live credentials and should be shared only with its intended recipient. Get the public connection guide from [team-kafka.md](../team-kafka.md).

The application CI/CD workflow validates repository changes and reconciles the ECS deployment. These operator infrastructure commands manage the persistent EC2 networking, system services, and credential lifecycles with the Atlas administration identity.

The [broker provisioning script](../../services/infra/broker.py) creates the instance and network group. The [KRaft setup](../../services/infra/kraft/) contains TLS generation, Kafka configuration, systemd setup, and topic and ACL creation. Use verified ARM64 Linux Kafka and Java distributions transferred over the private management connection. To initialize a new broker, run `python3 -m kraft.settings BROKER_IP PRIVATE_BUNDLE_DIR` from the infrastructure directory. Copy the verified `kafka.tgz`, `java.tgz`, generated configuration, `configure.sh` and `atlas-kafka.service` to a private staging directory on the broker, then run `sudo bash STAGING_DIR/configure.sh STAGING_DIR`. Re-running the installer preserves existing KRaft metadata, configuration and credentials and verifies the startup unit. The [cutover tool](../../services/infra/cutover.py) records the broker connection and scoped ECS password parameters. Recovery material for this pilot is stored in operator-only SecureStrings under `/atlas/pilot/kafka/operator/`. A rebuild with a new private IP requires a matching TLS certificate and updated connection settings and ECS revisions.

On the broker, use `sudo systemctl status atlas-kafka`, `sudo journalctl -u atlas-kafka`, `free -m` and `df -h /`. Check CPUCreditBalance in EC2 monitoring. A host failure or restart interrupts all Kafka traffic. Preserve the encrypted volume for recovery and use the archive for pre-cutover records. [EC2 Standard mode](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/burstable-performance-instances-standard-mode.html)

Use the private [pilot console and smoke test](../../services/README.md#live-verification) to verify Kafka routing with real jobs after changes. Glue in the pilot account has an organization-level access restriction. Its rejection is expected to arrive through Kafka until Glue is enabled in an approved account.
