# AWS connector

The [Mumbai ECS pilot](services/README.md) provides a shared AWS command topic, DynamoDB job registration, independent adapters for Batch, EC2/SSM, synchronous and asynchronous Lambda, Glue and ECS, an EventBridge observation publisher, and a private web console and CLI.

Use the [cross-account onboarding guide](docs/cross-account-onboarding.md) to prepare a team-owned AWS job and the [shared Kafka guide](docs/shared-kafka-access.md) to connect a Kafka client.

## Java workers and local simulator

The reactor builds six separate Spring Boot applications. Each service owns its Kafka group, command and observation topics, and persistence. See the [worker directory](workers), [route inventory](docs/route-inventory.md), and [local setup](compose/README.md).

From the repository root, use `mvn -f connectors/aws/pom.xml verify` for the AWS reactor or `mvn verify` for the full workspace.

## Push and deploy

This folder is the root of [atlas-connector-aws](https://github.com/Atlas-job-orchestration-engine/atlas-connector-aws). The platform keeps a complete integration snapshot. Commit and push connector work here first. The [Mumbai delivery workflow](.github/workflows/delivery.yml) tests services on pull requests and reconciles ECS and CloudFront on pushes to main. See the [pilot runbook](services/README.md).

For standalone Java CI, the pinned shared modules under build-support come from the platform revision recorded in build-support/PLATFORM_REVISION. Run `.github/workspace.sh /tmp/atlas-build` from a committed checkout and then `mvn -f /tmp/atlas-build/pom.xml verify`. Within atlas-platform, the reactor uses the live platform modules.
