# Adapter evidence record

File a sanitized record per supported integration row and environment. Include the worker version, configuration and route versions, platform/account scope, sanitized request, native receipt, native identity, observations, final technical state, controls, and available metrics. Reference authenticated logs without copying secret values or sensitive output into Git.

| Gate | Evidence |
| --- | --- |
| Local conformance | Valid and invalid fixtures, duplicate events, distinct attempts and tenant/route denial |
| Recovery | Restart before/after submission, ambiguous submission, late events, Kafka outage and outbox replay |
| Native sandbox | Approved target, real submit, start and terminal facts, cancellation where applicable, negative IAM checks |
| Atlas integration | Exact attempt binding, terminal/evidence criteria, AWS–Snowflake dependent release |
| Production | Traffic measurements, quota and throttling tests, recovery, rollback and on-call sign-off |

Record pass, fail, blocked or not applicable for each case. Simulator output is labeled `SIMULATOR` in observations. The repository includes example fixtures and carries no native validation evidence.
