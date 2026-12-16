\set ON_ERROR_STOP on
BEGIN;
SET LOCAL optimizer = off;
CREATE TEMP TABLE exec_squelch_base_20261216 (a int);
INSERT INTO exec_squelch_base_20261216 VALUES (1), (2);
DO $probe$
DECLARE
    i int;
    prev_name text := 'exec_squelch_base_20261216';
BEGIN
    FOR i IN 1..1200 LOOP
        EXECUTE format('CREATE TEMP VIEW exec_squelch_v%s AS SELECT a FROM %I LIMIT 1', i, prev_name);
        prev_name := format('exec_squelch_v%s', i);
    END LOOP;
END
$probe$;
EXPLAIN (COSTS OFF) SELECT * FROM exec_squelch_v1200;
SELECT * FROM exec_squelch_v1200;
SELECT 42;
ROLLBACK;
