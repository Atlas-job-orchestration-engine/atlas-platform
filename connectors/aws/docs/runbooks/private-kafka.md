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

The [broker provisioning script](../../services/infra/broker.py) creates the instance and network group. The [KRaft setup](../../services/infra/kraft/) contains TLS generation, Kafka configuration, systemd setup, and topic and ACL creation. Use verified ARM64 Linux Kafka and Java distributions transferred over the private management connection. Recovery material is stored in operator-only SecureStrings under `/atlas/pilot/kafka/operator/`. A rebuild with a new private IP requires a matching TLS certificate and updated connection settings and ECS revisions.

On the broker, use `sudo systemctl status atlas-kafka`, `sudo journalctl -u atlas-kafka`, `free -m` and `df -h /`. Check CPUCreditBalance in EC2 monitoring. A host failure or restart interrupts all Kafka traffic. Preserve the encrypted volume for recovery and use the archive for pre-cutover records. [EC2 Standard mode](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/burstable-performance-instances-standard-mode.html)

Use the private [pilot console and smoke test](../../services/README.md#live-verification) to verify Kafka routing with real jobs after changes. Glue in the pilot account has an organization-level access restriction. Its rejection is expected to arrive through Kafka until Glue is enabled in an approved account.
