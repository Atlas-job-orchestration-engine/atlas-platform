# Local AWS stack

From the repo root run:

```bash
docker compose -f connectors/aws/compose/compose.yaml up -d --build
docker compose -f connectors/aws/compose/compose.yaml logs -f glue batch
```

Kafka is available at `127.0.0.1:39092`. Readiness endpoints are `http://127.0.0.1:38081/actuator/health/readiness` for Glue and `http://127.0.0.1:38082/actuator/health/readiness` for Batch. PostgreSQL runs inside the Compose network. Each worker uses its own local database and role. Compose creates topic pairs for all six modes.

The local profile accepts only tenant `local`, application `mock-atlas`, and target `simulator` version 1. Use `./connectors/aws/integration-tests/run-smoke.sh` to drive the sample Kafka scenarios. Broker and database credentials in Compose are development fixtures.

Use `docker compose -f connectors/aws/compose/compose.yaml down` to stop the stack. The named database volume survives a normal stop.
