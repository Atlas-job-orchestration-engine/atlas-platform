# AWS connector workers

The reactor builds six separate Spring Boot applications. Each service owns its Kafka group, command and observation topics, and persistence. See the [worker directory](workers), [route inventory](docs/route-inventory.md), and [local setup](compose/README.md).

From the repository root, use `mvn -f connectors/aws/pom.xml verify` for the AWS reactor or `mvn verify` for the full workspace.
