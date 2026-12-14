CREATE USER atlas_glue WITH PASSWORD 'local_glue';
CREATE USER atlas_batch WITH PASSWORD 'local_batch';
CREATE DATABASE atlas_glue OWNER atlas_glue;
CREATE DATABASE atlas_batch OWNER atlas_batch;
REVOKE CONNECT ON DATABASE atlas_glue FROM PUBLIC;
REVOKE CONNECT ON DATABASE atlas_batch FROM PUBLIC;
