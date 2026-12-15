-- Run the first two statements as a superuser, then reconnect as dbsize_probe
-- and run the DO block and SELECT below.
CREATE ROLE dbsize_probe LOGIN;
CREATE SCHEMA dbsize_probe AUTHORIZATION dbsize_probe;

DO $$
DECLARE
    db_oid text;
    root_path text;
BEGIN
    SELECT oid::text INTO db_oid
      FROM pg_database WHERE datname = current_database();
    root_path := db_oid || '/' ||
        repeat('a', 255) || '/' || repeat('b', 255) || '/' ||
        repeat('c', 255) || '/' || repeat('d', 255) || '/' ||
        repeat('e', 255) || '/' || repeat('f', 255) || '/' ||
        repeat('g', 255) || '/' || repeat('h', 249 - length(db_oid));
    EXECUTE format('CREATE DIRECTORY TABLE dbsize_probe.dt_root WITH LOCATION %L',
                   root_path);
    EXECUTE format('CREATE DIRECTORY TABLE dbsize_probe.dt_child WITH LOCATION %L',
                   root_path || '/x');
END
$$;

SELECT pg_database_size(current_database());

-- Cleanup after testing a fixed server:
DROP DIRECTORY TABLE dbsize_probe.dt_child WITH CONTENT;
DROP DIRECTORY TABLE dbsize_probe.dt_root WITH CONTENT;
