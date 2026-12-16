SET client_min_messages = warning;
CREATE ROLE sqlseg_rentrig_10000_20261216;
CREATE SCHEMA sqlseg_rentrig_10000_20261216
    AUTHORIZATION sqlseg_rentrig_10000_20261216;
SET ROLE sqlseg_rentrig_10000_20261216;
SET search_path = sqlseg_rentrig_10000_20261216, pg_catalog;

CREATE FUNCTION trigfunc() RETURNS trigger
LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;

CREATE TABLE p0 (k int) PARTITION BY RANGE (k);

DO $$
DECLARE
    i int;
BEGIN
    FOR i IN 1..10000 LOOP
        IF i < 10000 THEN
            EXECUTE format(
                'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10) PARTITION BY RANGE (k)',
                i, i - 1);
        ELSE
            EXECUTE format(
                'CREATE TABLE sqlseg_rentrig_10000_20261216.p%s PARTITION OF sqlseg_rentrig_10000_20261216.p%s FOR VALUES FROM (0) TO (10)',
                i, i - 1);
        END IF;
    END LOOP;
END
$$;

CREATE TRIGGER trigger_old AFTER INSERT ON p0
    FOR EACH ROW EXECUTE FUNCTION trigfunc();
ALTER TRIGGER trigger_old ON p0 RENAME TO trigger_new;
SELECT count(*) FROM pg_catalog.pg_trigger
WHERE tgname IN ('trigger_old', 'trigger_new');
SELECT 42;

RESET ROLE;
DROP SCHEMA sqlseg_rentrig_10000_20261216 CASCADE;
DROP ROLE sqlseg_rentrig_10000_20261216;
