# AWS to Snowflake to AWS acceptance

1. Register Glue, Snowflake and Batch targets and record the immutable route and target versions.
2. Submit a Glue → Snowflake → Batch DAG through the real coordinator. Keep Snowflake blocked through Glue receipt and progress. Release it after Glue terminal and business evidence pass.
3. Delay or fail Snowflake's business result. Observe Batch staying blocked until the coordinator's policy allows release.
4. Replay an earlier Glue event, publish an observation on a mismatched worker topic and restart a worker. Assert that only valid evidence for the pinned attempt changes the coordinator's outcome.
5. Collect route bindings, observations, logical outcome events and DAG dependency state. Record throughput and blocked environment prerequisites with the run.

This is an integration scenario awaiting the real coordinator and the Snowflake adapter.
