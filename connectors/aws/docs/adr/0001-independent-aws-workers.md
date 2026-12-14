# ADR 0001 · One service per AWS execution mode

**Status** Proposed for Atlas core contract review. Implemented in the local simulator topology.

Each AWS execution mode owns a deployable service, Kafka consumer group, topic pair, runtime identity and database boundary. The same versioned libraries are embedded in each service. Atlas pins the immutable route before submitting the command.

The AWS v1 extension multiplexes requests and controls on a worker-specific command topic. Observations carry `workerId` and `routeVersion`. Atlas validates the trusted observation topic against the route binding before evaluating evidence. The universal baseline uses separate request/control topics and a shared observation topic. A compatibility relay, if required, belongs inside Atlas intake with trusted provenance validation and durable deduplication.

The partition key remains `tenantId:jobRunId`. The coordinator holds authority over new attempts, business outcome and DAG release. Ambiguous provider side effects stay pinned for reconciliation. Worker ownership isolation adds deployable and IAM boundaries that each mode can evolve and scale independently.
