# AWS route inventory

All routes use `connectorType=AWS`, `routeVersion=1` and partition key `tenantId:jobRunId`. Each `atlas-worker-aws-…-v1` group is further isolated by environment. [Machine-readable catalog](../../../atlas-execution-coordinator/routing-and-intake/src/main/resources/aws-worker-routes.v1.json)

| Worker | Job type | Command topic | Observation topic | Base consumer group |
| --- | --- | --- | --- | --- |
| [aws-batch](../workers/batch) | `AWS_BATCH_JOB` | `atlas.execution.command.aws.batch.v1` | `atlas.execution.observed.aws.batch.v1` | `atlas-worker-aws-batch-v1` |
| [aws-ec2-ssm](../workers/ec2-ssm) | `EC2_SSM_COMMAND` | `atlas.execution.command.aws.ec2-ssm.v1` | `atlas.execution.observed.aws.ec2-ssm.v1` | `atlas-worker-aws-ec2-ssm-v1` |
| [aws-lambda-sync](../workers/lambda-sync) | `LAMBDA_SYNC` | `atlas.execution.command.aws.lambda-sync.v1` | `atlas.execution.observed.aws.lambda-sync.v1` | `atlas-worker-aws-lambda-sync-v1` |
| [aws-lambda-async](../workers/lambda-async) | `LAMBDA_ASYNC` | `atlas.execution.command.aws.lambda-async.v1` | `atlas.execution.observed.aws.lambda-async.v1` | `atlas-worker-aws-lambda-async-v1` |
| [aws-glue](../workers/glue) | `GLUE_ETL_JOB` | `atlas.execution.command.aws.glue.v1` | `atlas.execution.observed.aws.glue.v1` | `atlas-worker-aws-glue-v1` |
| [aws-ecs](../workers/ecs) | `ECS_RUN_TASK` | `atlas.execution.command.aws.ecs.v1` | `atlas.execution.observed.aws.ecs.v1` | `atlas-worker-aws-ecs-v1` |

Production route admission is disabled for all six workers.
