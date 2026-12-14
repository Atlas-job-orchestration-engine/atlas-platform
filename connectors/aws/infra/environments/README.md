# Connector host environment

Run Terraform here with the approved provider account and private cluster, network and identities. Supply a worker map keyed by mode. Each value carries one image digest, an ECS task role, a dedicated execution role, worker-specific security groups, environment variables and secret references. The default worker map is empty and task counts default to zero.

Keep Kafka ACLs and PostgreSQL principal assignments aligned with the [route inventory](../../docs/route-inventory.md). Review the plan in the environment's approved change process. This composition does not configure AWS deploy credentials in GitHub Actions.
