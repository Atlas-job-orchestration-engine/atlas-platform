# Contributing to Atlas Platform

1. Claim an integration row or [AWS work package](connectors/aws/docs/work-packages.md). Record the exact job type, owner, prerequisites, and capability scope.
2. Agree on native identity and lifecycle evidence with the observation developer. Reuse the contracts and shared runtime. Keep the adapter isolated from other workers and the DAG.
3. Verify the Maven reactor and the affected worker. Start with simulator evidence, then capture approved native sandbox evidence for the supported job type.
4. Open a focused PR with test commands, verified outcomes, migration compatibility, and remaining blockers. Request review from the connector pair and the Atlas core owner for shared contract or route changes.

Keep credentials, raw job output, and sensitive account or target data outside the repo. Use the [evidence template](connectors/aws/docs/evidence/README.md) for sanitized proof.
