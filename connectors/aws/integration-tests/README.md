# AWS worker integration tests

Start the [local Compose stack](../compose), then run `./connectors/aws/integration-tests/run-smoke.sh` from the repo root. The smoke suite uses two Kafka topics and two PostgreSQL-backed workers. It checks duplicate delivery, independent native identities and observation streams, early cancellation and unknown submission.

Full mixed-technology acceptance needs the Atlas coordinator and Snowflake worker. Run the [mixed chain scenario](mixed-technology.md) after those paths are available.
