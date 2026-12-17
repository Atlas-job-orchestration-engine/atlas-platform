# Worker runbooks

| Symptom | Action |
| --- | --- |
| Command sits in Kafka | Check the worker's readiness, Flyway result, consumer group lag and topic permissions. Compare the record key and route to the pinned attempt. |
| Quarantined command | Read the redacted reason and Kafka coordinates from `command_quarantine`. Check the original via authorized access. Replay the same event only when the defect can be resolved without changing its identity and payload. |
| UNKNOWN after submission | Preserve the attempt and idempotency key. Reconcile with provider evidence and the registered native identity. Escalate unresolved cases to Atlas core and the application owner before authorizing another attempt. |
| Observation backlog | Check broker/producer health and unpublished outbox age. Recover delivery using existing outbox rows. Intake deduplicates by event ID. |
| Credential or event ingress outage | Pause new admission for the affected route. Restore the approved IAM or delivery path and reconcile pinned attempts before resuming. |
| Rolling deployment | Keep existing attempts pinned and preserve the database, outbox and Kafka group. Validate migration compatibility and observe a canary before broad rollout. |

For local diagnosis, use the [Compose guide](../../compose/README.md).

## Private Kafka

- [Mumbai broker operations](private-kafka.md)
