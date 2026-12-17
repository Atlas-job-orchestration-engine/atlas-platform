# Atlas Kafka for connector teams

Connect to `172.31.65.223:9098` in Mumbai over a private route. An AWS workload needs a route from its VPC. For laptop development, use an approved VPN or run the client on an approved development host with broker access. Send Atlas your connector name and preferred access path. For an AWS VPC, include the account ID, region, VPC ID, and client subnet IDs.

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
