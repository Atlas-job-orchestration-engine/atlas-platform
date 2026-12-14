# AWS authentication helpers

`TargetRoleCredentials` converts a trusted registered role binding into an AWS SDK v2 refreshable STS provider. The adapter supplies a configured STS client with an approved region and endpoint. Resolve bindings from the Atlas registry and close providers when clients are retired.

Production work includes tenant-scoped cache keys, trust-policy validation, audit metadata, scoped permissions and workload-specific SDK retry policies. Keep automatic retries disabled for ambiguous side-effecting APIs unless their native idempotency conditions are established.
