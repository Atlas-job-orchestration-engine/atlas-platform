# AWS infrastructure

The reference deployment uses a private ECS Fargate service per worker. The [service module](modules/worker-service) accepts pre-provisioned network and workload identities. [Target account](target-account) defines a workload-scoped STS trust boundary. [Environments](environments) composes separate services for a host account.

Provision Kafka ACLs, PostgreSQL roles, secrets, network routes and environment-specific approval with the owning platform teams. The local simulator profile runs in Compose. The ECS template is for a future native worker artifact after the application, target registration and IAM prerequisites pass review.
