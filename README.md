# Atlas Platform

Atlas Platform is the team workspace for developing execution connectors. Atlas pins each authorized attempt to a worker. The worker reports execution evidence and the Atlas coordinator decides the logical outcome before advancing the DAG.

## Repository

The platform and AWS connector have separate Git histories in the same working directory. See [pushing changes and running deployments](DELIVERY.md) before changing branches or updating the connector.

Use the [AWS connector pilot](connectors/aws/services/README.md) to register and run AWS jobs through the private ECS console or CLI. It uses one private Kafka broker and a DynamoDB registry.

| Path | Purpose |
| --- | --- |
| [connector-platform/contracts](connector-platform/contracts) | Proposed v1 schemas, Java ports and fixtures |
| [connector-platform/worker-runtime](connector-platform/worker-runtime) | Shared Spring Boot Kafka and PostgreSQL runtime embedded in each worker |
| [connector-platform/testkit](connector-platform/testkit) | Simulated provider and Mock Atlas |
| [atlas-execution-coordinator/routing-and-intake](atlas-execution-coordinator/routing-and-intake) | Route catalog and coordinator-side validation starter |
| [connectors/aws](connectors/aws) | AWS Maven reactor, six workers, local Compose, infrastructure and operations guides |
| [connectors/snowflake](connectors/snowflake) | Snowflake integration workspace and team handoff |

## Quick start

Install Java 21, Maven 3.9+, and Docker with Compose v2.

```bash
mvn clean verify
docker compose -f connectors/aws/compose/compose.yaml up -d --build
./connectors/aws/integration-tests/run-smoke.sh
docker compose -f connectors/aws/compose/compose.yaml down
```

Compose starts Kafka, PostgreSQL, and independent Batch and Glue simulator workers. The smoke runner publishes commands using Mock Atlas and verifies that each worker produces evidence on its own topic. Details and logs are in the [local development guide](connectors/aws/compose/README.md).

Build one worker and its Maven dependencies with `mvn -pl :atlas-aws-glue -am verify`. Build its image using `docker build -f connectors/aws/workers/glue/Dockerfile -t atlas-aws-glue:local .`.

## Work on a connector

Read the [attached development standard](connector-platform/contracts/docs/Atlas_Universal_Connector_Development_Standard.md) and the [AWS worker guide](connectors/aws/docs/README.md). The [AWS route inventory](connectors/aws/docs/route-inventory.md) describes the AWS-specific proposal for topics and worker identity. The [contribution guide](CONTRIBUTING.md) lists the handoff expected for each adapter.

The Java applications support local simulation. The deployed Mumbai pilot uses independent Python services for Batch, EC2/SSM, Lambda Sync, Lambda Async, Glue and ECS. The Snowflake directory is a team handoff.

## CI and image packaging

[Connector CI](.github/workflows/connector-ci.yml) validates the reactor, packages the six images and exercises the local two-worker smoke path. [Worker release](.github/workflows/worker-release.yml) publishes one explicitly tagged or selected image to GHCR. Runtime deployment and route enablement are separate operations.
