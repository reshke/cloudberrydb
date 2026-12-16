\set ON_ERROR_STOP off
SET statement_timeout = '2min';
SET optimizer = off;
CREATE TEMP TABLE exec_squelch_base_20261216 (a int);
INSERT INTO exec_squelch_base_20261216 VALUES (1), (2);
DO $probe$
DECLARE
    i int;
    prev_name text := 'exec_squelch_base_20261216';
BEGIN
    FOR i IN 1..4000 LOOP
        EXECUTE format('CREATE TEMP VIEW exec_squelch_v%s AS SELECT a FROM %I LIMIT 1', i, prev_name);
        prev_name := format('exec_squelch_v%s', i);
    END LOOP;
END
$probe$;
SELECT * FROM exec_squelch_v4000;
SELECT 42;
