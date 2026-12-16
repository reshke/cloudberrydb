\set ON_ERROR_STOP on
SET client_min_messages = warning;
CREATE SCHEMA sqlseg_squelch_views_20261216;
CREATE TABLE sqlseg_squelch_views_20261216.base (a int) DISTRIBUTED BY (a);
INSERT INTO sqlseg_squelch_views_20261216.base SELECT generate_series(1, 10000);
CREATE VIEW sqlseg_squelch_views_20261216.v0 AS
    SELECT a FROM sqlseg_squelch_views_20261216.base;
DO $$
DECLARE i int;
BEGIN
    FOR i IN 1..1000 LOOP
        EXECUTE format(
            'CREATE VIEW sqlseg_squelch_views_20261216.v%s AS SELECT a FROM sqlseg_squelch_views_20261216.v%s ORDER BY a + 1 LIMIT 100',
            i, i - 1);
    END LOOP;
END
$$;
SET optimizer = off;
SELECT a FROM sqlseg_squelch_views_20261216.v1000 LIMIT 1;
SELECT 42;
DROP SCHEMA sqlseg_squelch_views_20261216 CASCADE;
