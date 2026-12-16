\set ON_ERROR_STOP on
SET client_min_messages = warning;
SET statement_timeout = '180s';
SET optimizer = off;
CREATE SCHEMA sqlseg_tuplebound_20261216;
CREATE TABLE sqlseg_tuplebound_20261216.base (a int) DISTRIBUTED BY (a);
INSERT INTO sqlseg_tuplebound_20261216.base SELECT generate_series(1, 10);
CREATE VIEW sqlseg_tuplebound_20261216.v0 WITH (security_barrier=true) AS SELECT a FROM sqlseg_tuplebound_20261216.base;
DO $$
DECLARE i int;
BEGIN
    FOR i IN 1..1200 LOOP
        EXECUTE format('CREATE VIEW sqlseg_tuplebound_20261216.v%s WITH (security_barrier=true) AS SELECT a FROM sqlseg_tuplebound_20261216.v%s', i, i - 1);
    END LOOP;
END
$$;
EXPLAIN (COSTS OFF) SELECT a FROM sqlseg_tuplebound_20261216.v1200 LIMIT 1;
SELECT a FROM sqlseg_tuplebound_20261216.v1200 LIMIT 1;
SELECT 42;
DROP SCHEMA sqlseg_tuplebound_20261216 CASCADE;
