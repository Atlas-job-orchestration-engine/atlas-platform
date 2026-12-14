# ECS worker service module

The module deploys one immutable image digest to an existing private Fargate cluster, logs to a dedicated group, and uses supplied ECS execution and worker task roles. Pass worker-specific Kafka and database settings via environment and secret references. Supply private subnets, security groups and network access to the registries, Kafka, PostgreSQL and approved AWS endpoints.

This module expects a native-capable worker and an approved route binding. Start at zero tasks through the environment composition while validating infrastructure setup.
