-- One Postgres instance holds the three databases the stack needs, mirroring
-- the single RDS instance in the cloud environments.
CREATE DATABASE airflow;
CREATE DATABASE metabase;
