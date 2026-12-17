# AWS worker integration tests

For real AWS execution, set an approved `AWS_PROFILE`, run `--aws-check` and choose **one** of `--aws` (direct) or `--aws-kafka` (local Kafka and PostgreSQL with a native adapter). Each run can incur AWS charges.

For a single job, use the [registration CLI guide](src/test/cli/README.md), [filled examples](src/test/cli/examples) and [blank templates](src/test/cli/templates). Run `./connectors/aws/integration-tests/src/test/cli/atlas` from the repository root and enter one JSON file path. Use `--register` to preview the IAM and target configuration or `--live` to test a session-local PostgreSQL lookup and Kafka simulator trace.

Start the [local Compose stack](../compose), then run `./connectors/aws/integration-tests/run-smoke.sh` from the repo root. The smoke suite uses two Kafka topics and two PostgreSQL-backed workers. It checks duplicate delivery, independent native identities and observation streams, early cancellation and unknown submission.

Full mixed-technology acceptance needs the Atlas coordinator and Snowflake worker. Run the [mixed chain scenario](mixed-technology.md) after those paths are available.
