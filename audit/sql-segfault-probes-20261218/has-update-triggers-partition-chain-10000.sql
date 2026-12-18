\set ON_ERROR_STOP on
\timing on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS sqlseg_has_trig_10000 CASCADE;
DROP ROLE IF EXISTS sqlseg_has_trig_10000;
CREATE ROLE sqlseg_has_trig_10000;
GRANT CREATE ON DATABASE template1 TO sqlseg_has_trig_10000;
CREATE SCHEMA sqlseg_has_trig_10000 AUTHORIZATION sqlseg_has_trig_10000;
SET ROLE sqlseg_has_trig_10000;
SET search_path = sqlseg_has_trig_10000, pg_catalog;
CREATE TABLE p0(k int, v int) DISTRIBUTED BY (k) PARTITION BY RANGE (k);
DO $$
DECLARE
    i int;
BEGIN
    FOR i IN 1..10000 LOOP
        IF i < 10000 THEN
            EXECUTE format(
                'CREATE TABLE sqlseg_has_trig_10000.p%s PARTITION OF sqlseg_has_trig_10000.p%s FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (k)',
                i, i - 1);
        ELSE
            EXECUTE format(
                'CREATE TABLE sqlseg_has_trig_10000.p%s PARTITION OF sqlseg_has_trig_10000.p%s FOR VALUES FROM (0) TO (10)',
                i, i - 1);
        END IF;
    END LOOP;
END
$$;
CREATE TRIGGER leaf_update BEFORE UPDATE ON p10000
    FOR EACH ROW EXECUTE FUNCTION pg_catalog.suppress_redundant_updates_trigger();
EXPLAIN (COSTS OFF) UPDATE p0 SET k = k + 1 WHERE k = 1;
SELECT 42;
RESET ROLE;
DROP SCHEMA sqlseg_has_trig_10000 CASCADE;
DROP ROLE sqlseg_has_trig_10000;
