-- Add missing simulator databases to the local Compose volume, including older volumes.
WITH workers(name) AS (VALUES ('ecs'), ('ec2_ssm'), ('lambda_sync'), ('lambda_async'), ('coordinator_test'))
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', 'atlas_' || name, 'local_' || replace(name, '_test', ''))
FROM workers WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'atlas_' || name)
\gexec
SELECT format('CREATE DATABASE %I OWNER %I', rolname, rolname)
FROM pg_roles WHERE rolname IN ('atlas_ecs','atlas_ec2_ssm','atlas_lambda_sync','atlas_lambda_async','atlas_coordinator_test')
AND NOT EXISTS (SELECT FROM pg_database WHERE datname = rolname)
\gexec
REVOKE CONNECT ON DATABASE atlas_ecs, atlas_ec2_ssm, atlas_lambda_sync, atlas_lambda_async, atlas_coordinator_test FROM PUBLIC;
