# Routing and observation intake

[Route catalog](src/main/resources/aws-worker-routes.v1.json) lists the proposed worker registrations. [ACL matrix](kafka-acl-matrix.md) describes the service principal boundaries. `PinnedAttempt` illustrates the same-attempt routing and observation checks.

Atlas should validate target and application authorization before allocating an attempt. Persist the immutable binding and command outbox entry in the same coordinator transaction. Use that binding for request replay and controls. Intake passes the Kafka source topic from trusted broker metadata and validates the partition key, attempt, pinned target version and worker. Deduplicate by event ID and enforce native identity continuity before applying exit criteria. The composition in this directory is a library and guide for core integration. The running coordinator and its database are separate deliverables.
