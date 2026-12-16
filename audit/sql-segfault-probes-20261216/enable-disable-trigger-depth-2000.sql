\set ON_ERROR_STOP on
SET client_min_messages = warning;
CREATE ROLE sqlseg_edtrig_2000_20261216;
CREATE SCHEMA sqlseg_edtrig_2000_20261216 AUTHORIZATION sqlseg_edtrig_2000_20261216;
SET ROLE sqlseg_edtrig_2000_20261216;
SET search_path = sqlseg_edtrig_2000_20261216, pg_catalog;
CREATE FUNCTION trigfunc() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
CREATE TABLE p0 (k int) PARTITION BY RANGE (k);
DO $$
DECLARE i int;
BEGIN
    FOR i IN 1..2000 LOOP
        IF i < 2000 THEN
            EXECUTE format(
                'CREATE TABLE sqlseg_edtrig_2000_20261216.p%s PARTITION OF sqlseg_edtrig_2000_20261216.p%s FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (k)',
                i, i - 1);
        ELSE
            EXECUTE format(
                'CREATE TABLE sqlseg_edtrig_2000_20261216.p%s PARTITION OF sqlseg_edtrig_2000_20261216.p%s FOR VALUES FROM (0) TO (10)',
                i, i - 1);
        END IF;
    END LOOP;
END
$$;
SELECT 42;
CREATE TRIGGER row_clone AFTER INSERT ON p0
    FOR EACH ROW EXECUTE FUNCTION trigfunc();
SELECT count(*) AS cloned_triggers FROM pg_catalog.pg_trigger
WHERE tgname = 'row_clone';
ALTER TABLE p0 DISABLE TRIGGER row_clone;
SELECT count(*) AS disabled_triggers FROM pg_catalog.pg_trigger
WHERE tgname = 'row_clone' AND tgenabled = 'D';
SELECT 42;
RESET ROLE;
DROP SCHEMA sqlseg_edtrig_2000_20261216 CASCADE;
DROP ROLE sqlseg_edtrig_2000_20261216;
