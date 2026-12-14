# Worker runtime

The Spring Boot runtime is embedded in each worker. The local starter commits command intake and deduplication before acknowledging Kafka. It retains dispatch intent, uses expiring database leases and fences, and atomically records observations in a durable, sequenced outbox. Ambiguous submission is preserved as UNKNOWN. It is never automatically submitted again.

Set the `local-simulator` Spring profile, `ATLAS_SIMULATOR_ENABLED=true`, the worker Kafka group and broker, and a worker-specific Spring datasource. New native adapters and authenticated registry resolution need production assembly work. See the [AWS operations guide](../../connectors/aws/docs/runbooks/README.md).
