-- One Postgres instance holds the three databases the stack needs, mirroring
-- the single RDS instance in the cloud environments.
CREATE DATABASE airflow;
CREATE DATABASE metabase;

-- The CDC pipeline needs a role with REPLICATION. It owns nothing, so it can
-- read the WAL without being able to change the application's data.
CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'replicator';
GRANT CONNECT ON DATABASE appdb TO replicator;
