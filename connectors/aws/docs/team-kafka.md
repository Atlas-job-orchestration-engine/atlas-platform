# Atlas Kafka for connector teams

## Connect from your laptop

1. Install [WireGuard](https://www.wireguard.com/install/) on Windows, macOS or Linux.
2. Get your team's `atlaswg.conf` and Kafka password privately from the Atlas owner.
3. Import the profile into WireGuard and activate it. No AWS account is needed.
4. Start your application on the VPN-connected laptop with the settings below.

| Setting | Value |
| --- | --- |
| WireGuard gateway | `13.235.118.34:51820` (UDP, Elastic IP) |
| Kafka bootstrap server | `172.31.65.223:9098` |
| Kafka security protocol | `SASL_SSL` |
| SASL mechanism | `SCRAM-SHA-512` |
| TLS certificate | [atlas-kafka-ca.pem](atlas-kafka-ca.pem) |

The tunnel routes only the Kafka broker address, and the gateway permits only TCP 9098 through it. Keep your profile private. Each initial profile supports one active device at a time. Ask Atlas for an additional device profile if needed.

## Team topics

| Team | Consume commands | Produce observations |
| --- | --- | --- |
| Snowflake | `atlas.execution.requested.snowflake.v1` | `atlas.execution.observed.snowflake.v1` |
| Mainframe | `atlas.execution.requested.mainframe.v1` | `atlas.execution.observed.mainframe.v1` |
| HTTP | `atlas.execution.requested.http.v1` | `atlas.execution.observed.http.v1` |
| OpenShift (lane `team`) | `atlas.execution.command.openshift.team.v1` | `atlas.execution.observed.openshift.team.v1` |

## Authentication

Download the [broker CA certificate](atlas-kafka-ca.pem) and get your team's password from Atlas privately. Use username `atlas-team-<team>` and a consumer group beginning with `atlas-team-<team>-`, for example `atlas-team-mainframe-worker`. Replicas of one worker share a group. Use a separate group for your test client.

For Kafka CLI tools, save this as `client.properties` and restrict it to your user (`chmod 600 client.properties`). Use your workload's secret store for deployed connectors.

```properties
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="atlas-team-TEAM" password="TEAM_PASSWORD";
ssl.truststore.type=PEM
ssl.truststore.location=/path/to/atlas-kafka-ca.pem
```

## Application example (Python)

Install `kafka-python` and set `TEAM`, `KAFKA_PASSWORD`, `COMMAND_TOPIC`, and `OBSERVATION_TOPIC` in your environment. Use your application's secret store for the password.

```python
import os
import ssl
import json
from kafka import KafkaConsumer, KafkaProducer

team = os.environ["TEAM"]
config = dict(
    bootstrap_servers=["172.31.65.223:9098"],
    security_protocol="SASL_SSL",
    sasl_mechanism="SCRAM-SHA-512",
    sasl_plain_username="atlas-team-" + team,
    sasl_plain_password=os.environ["KAFKA_PASSWORD"],
    ssl_context=ssl.create_default_context(cafile="atlas-kafka-ca.pem"),
)
consumer = KafkaConsumer(os.environ["COMMAND_TOPIC"], **config,
    group_id=f"atlas-team-{team}-worker", enable_auto_commit=False,
    auto_offset_reset="earliest")
producer = KafkaProducer(**config, acks="all", enable_idempotence=True)

def publish_observation(record, observation):
    producer.send(os.environ["OBSERVATION_TOPIC"], key=record.key,
                  value=json.dumps(observation).encode()).get(timeout=30)

# In your connector's processing loop, deserialize with json.loads(record.value).
# Call publish_observation with the result and commit after durable processing.
```

## Consume and publish

With Apache Kafka's CLI on your path, set `COMMAND_TOPIC` and `OBSERVATION_TOPIC` from the table and `TEAM` to your team slug.

```sh
kafka-console-consumer.sh --bootstrap-server 172.31.65.223:9098 \
  --consumer.config client.properties --topic "$COMMAND_TOPIC" \
  --group "atlas-team-$TEAM-worker" --property print.key=true

kafka-console-producer.sh --bootstrap-server 172.31.65.223:9098 \
  --producer.config client.properties --topic "$OBSERVATION_TOPIC" \
  --property parse.key=true --property 'key.separator=|'
```

On the producer, enter one line per record as `tenantId:jobRunId|<JSON>`. Use the same key for the command and every observation. Preserve the command's `jobRunId` and `attemptId`, and set observation `causationId` to its `eventId`. Commit offsets after durable processing.

To test the reverse direction, start a consumer on `$OBSERVATION_TOPIC` with group `atlas-team-$TEAM-smoke`, then publish a registered test command to `$COMMAND_TOPIC`. Match the result by run and attempt ID. A connector must be running to generate an observation. Use the [request schema](../build-support/connector-platform/contracts/src/main/resources/schemas/execution-requested.v1.schema.json) and [observation schema](../build-support/connector-platform/contracts/src/main/resources/schemas/execution-observed.v1.schema.json) or the equivalent version in your connector repo.

## Retrieve profiles (Atlas owner only)

From `services/infra`, use an authorized Atlas operator profile to export a complete connection bundle.

```sh
AWS_PROFILE=atlas-demo python3 -m kraft.export_team --team snowflake --output /tmp/atlas-private-bundles
```

Send the ZIP only to the corresponding team through a private channel. Individual SecureStrings can also be retrieved from Parameter Store using the commands below.

```sh
TEAM=snowflake
umask 077
mkdir -p "atlas-credentials-$TEAM"
chmod 700 "atlas-credentials-$TEAM"
aws ssm get-parameter --profile atlas-demo --region ap-south-1 \
  --name "/atlas/pilot/kafka/teams/$TEAM/wireguard" \
  --with-decryption --query Parameter.Value --output text > "atlas-credentials-$TEAM/atlaswg.conf"
aws ssm get-parameter --profile atlas-demo --region ap-south-1 \
  --name "/atlas/pilot/kafka/teams/$TEAM/password" \
  --with-decryption --query Parameter.Value --output text > "atlas-credentials-$TEAM/kafka-password.txt"
```

The WireGuard gateway uses a reserved Elastic IP that persists across EC2 reboots and stop/start cycles. If you received an earlier profile, edit the loaded tunnel's `Endpoint` once to `13.235.118.34:51820`. Your existing WireGuard key and Kafka password remain valid.
