-- Runs once when the postgres container is created (docker-entrypoint-initdb.d).
-- The services never use the superuser:
--   pred_owner  owns the database and runs the Flyway migrations
--   pred_app    used by the gateway and the workers: read and write rows, no DDL
CREATE ROLE pred_owner LOGIN PASSWORD 'pred_owner';
CREATE ROLE pred_app LOGIN PASSWORD 'pred_app';
CREATE DATABASE predictions OWNER pred_owner;
\connect predictions
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO pred_app;
ALTER DEFAULT PRIVILEGES FOR ROLE pred_owner IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE ON TABLES TO pred_app;
